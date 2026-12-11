//! What a crash inside a write can leave on disk, every case of it, for a store's tests over `MemoryFiles`: write,
//! crash at each point, open what is left, and check that what the store confirmed before reads back.

use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use axon::files::{FileFuture, FileOp, Files, MemoryFiles};

/// Memory files that keep every op applied to them: [`take`](Self::take) the ops of a write to crash inside it.
#[derive(Clone, Default)]
pub struct RecordingFiles {
    pub inner: MemoryFiles,
    ops: Arc<Mutex<Vec<FileOp>>>,
}

impl RecordingFiles {
    /// The ops applied since the last take.
    pub fn take(&self) -> Vec<FileOp> {
        std::mem::take(&mut *self.ops.lock().expect("ops"))
    }
}

impl Files for RecordingFiles {
    fn list(&self) -> FileFuture<Vec<(String, u64)>> {
        self.inner.list()
    }
    fn read(&self, name: &str) -> FileFuture<Vec<u8>> {
        self.inner.read(name)
    }
    fn read_range(&self, name: &str, offset: u64, len: usize) -> FileFuture<Vec<u8>> {
        self.inner.read_range(name, offset, len)
    }
    fn apply(&self, ops: Vec<FileOp>) -> FileFuture<()> {
        self.ops.lock().expect("ops").extend(ops.iter().cloned());
        self.inner.apply(ops)
    }
}

/// How many ends [`crashed`] tells apart for a write of `ops`, one for each `n` below it (saturating at `u64::MAX`,
/// where a test draws `n` rather than going through them).
pub fn crash_points(ops: &[FileOp]) -> u64 {
    landed(ops).map(|at| ends(&grown(&ops[at..]))).fold(0, u64::saturating_add)
}

/// What a crash inside a write leaves of its `ops`, `n` picking which (modulo [`crash_points`]), as `Files` allows and
/// the World's `Crash::Machine` may: the ops before some op that is not an append, which lands whole, with every
/// append before it, which `Files` synced first; then of the appends up to the next such op, each file keeps some of
/// what they add to it, the first bytes, from none to all, or not even the file a first append creates. So every byte
/// of each append ends a write, and every op that is not one lands whole or not at all: a `Replace` never in part.
/// Some ends come twice: keeping none of a file that was there is the same as not appending to it. A `Write` is taken
/// as such an op, whole or not at all, though `Files` lets it land in part: a store that writes over bytes tears its
/// writes itself (`files::Log`'s tests do).
pub fn crashed(ops: &[FileOp], n: u64) -> Vec<FileOp> {
    let mut n = n % crash_points(ops);
    for at in landed(ops) {
        let files = grown(&ops[at..]);
        let count = ends(&files);
        if n >= count {
            n -= count;
            continue;
        }
        // None: not appended to at all; Some(k): its first k bytes.
        let mut keep: Vec<_> = files
            .into_iter()
            .map(|(name, len)| {
                let kept = (n % (len + 2)).checked_sub(1);
                n /= len + 2;
                (name, kept)
            })
            .collect();
        let mut left = ops[..at].to_vec();
        for op in &ops[at..] {
            let FileOp::Append(name, data) = op else { break };
            let kept = &mut keep.iter_mut().find(|(file, _)| *file == name).expect("each file appended to").1;
            if let Some(kept) = kept {
                let part = (*kept).min(data.len() as u64);
                *kept -= part;
                left.push(FileOp::Append(name.clone(), data.slice(..part as usize)));
            }
        }
        return left;
    }
    unreachable!("n is below the count of every end")
}

/// Every crash inside a write of `ops` to `files`, each on a copy of them, with the `n` that [`crashed`] takes for
/// it: `files` stays as it is.
pub fn crashes(files: &MemoryFiles, ops: &[FileOp]) -> impl Iterator<Item = (u64, MemoryFiles)> + use<> {
    let base = files.fork();
    let ops = ops.to_vec();
    (0..crash_points(&ops)).map(move |n| {
        let copy = base.fork();
        ready(copy.apply(crashed(&ops, n)));
        (n, copy)
    })
}

/// Deterministically enumerates crash states of `ops` applied to `files`, including partial prefix and tail-first
/// torn [`FileOp::Write`] overwrites and torn [`FileOp::Append`] writes (matching real preallocated-segment crash
/// semantics on ext4/XFS/NVMe), bounded to at most `sample_budget` states.
///
/// Key structural boundaries (nothing landed, every op boundary, header/frame/sector offsets, midpoints, and
/// complete landing) are always prioritized before strided interior byte offsets.
pub fn crashes_with_writes(files: &MemoryFiles, ops: &[FileOp], sample_budget: usize) -> Vec<(u64, MemoryFiles)> {
    if sample_budget == 0 {
        return Vec::new();
    }

    #[derive(Clone, Copy)]
    enum Tear {
        WholePrefix(usize),
        /// Op `idx` landed its first `bytes` bytes (`tail_first == false`) or its bytes from `bytes..` (`tail_first == true`).
        Partial {
            idx: usize,
            bytes: usize,
            tail_first: bool,
        },
    }

    struct InteriorSegment {
        idx: usize,
        start_pos: usize,
        count: usize,
        key_cuts: Vec<usize>,
    }

    let mut priority = Vec::with_capacity(ops.len() * 25 + 2);
    let mut interior_segs: Vec<InteriorSegment> = Vec::with_capacity(ops.len());
    let mut total_interior = 0usize;

    // Always include untouched base state and every op boundary.
    priority.push(Tear::WholePrefix(0));
    for (idx, op) in ops.iter().enumerate() {
        let len = match op {
            FileOp::Append(_, b) | FileOp::Write(_, _, b) => b.len(),
            FileOp::Truncate(..) | FileOp::Remove(_) | FileOp::Replace(..) => 0,
        };
        if len > 0 {
            // Prioritize protocol-relevant offsets: header/CRC/frame boundaries, sector edges, and midpoint.
            let mut key_cuts: Vec<usize> = [1, 4, 8, 16, 32, 35, 44, 64, 512, 4096, len / 2, len.saturating_sub(1)]
                .into_iter()
                .filter(|&k| k > 0 && k < len)
                .collect();
            key_cuts.sort_unstable();
            key_cuts.dedup();
            for &k in &key_cuts {
                priority.push(Tear::Partial { idx, bytes: k, tail_first: false });
                priority.push(Tear::Partial { idx, bytes: k, tail_first: true });
            }
            let non_key_offsets = (len - 1).saturating_sub(key_cuts.len());
            if non_key_offsets > 0 {
                let count = non_key_offsets * 2;
                interior_segs.push(InteriorSegment { idx, start_pos: total_interior, count, key_cuts });
                total_interior += count;
            }
        }
        priority.push(Tear::WholePrefix(idx + 1));
    }

    let interior_at = |pos: usize| -> Tear {
        let seg_idx = interior_segs.partition_point(|s| s.start_pos + s.count <= pos);
        let seg = &interior_segs[seg_idx];
        let local = pos - seg.start_pos;
        let offset_rank = local / 2;
        let tail_first = (local & 1) == 1;
        let mut k = 1 + offset_rank;
        for &cut in &seg.key_cuts {
            if cut <= k {
                k += 1;
            } else {
                break;
            }
        }
        Tear::Partial { idx: seg.idx, bytes: k, tail_first }
    };

    let mut chosen: Vec<(u64, Tear)> = Vec::with_capacity(sample_budget.min(priority.len() + total_interior));
    let mut next_id = 0u64;
    if priority.len() <= sample_budget {
        for tear in priority {
            chosen.push((next_id, tear));
            next_id += 1;
        }
        let rem = sample_budget - chosen.len();
        if rem > 0 && total_interior > 0 {
            if total_interior <= rem {
                for pos in 0..total_interior {
                    chosen.push((next_id, interior_at(pos)));
                    next_id += 1;
                }
            } else {
                // Deterministic uniform stride across remaining interior points.
                for s in 0..rem {
                    let pos = (s * total_interior) / rem;
                    chosen.push((next_id + pos as u64, interior_at(pos)));
                }
            }
        }
    } else {
        // Priority set itself exceeds sample_budget: always keep 0 and full end, stride the middle.
        chosen.push((0, priority[0]));
        if sample_budget > 1 {
            let last = priority.len() - 1;
            let middle = sample_budget - 2;
            for s in 0..middle {
                let pos = 1 + (s * (last - 1)) / middle.max(1);
                chosen.push((pos as u64, priority[pos]));
            }
            chosen.push((last as u64, priority[last]));
        }
    }

    // Precompute each prefix state once via copy-on-write forks so every tear forks from its op boundary.
    // Flatten intermediate prefixes once so child partial tears layer as zero-copy overlays instead of re-materializing.
    let mut prefixes = Vec::with_capacity(ops.len() + 1);
    let base = files.fork();
    base.flatten();
    prefixes.push(base);
    for (i, op) in ops.iter().enumerate() {
        let next = prefixes.last().expect("base prefix").fork();
        ready(next.apply(vec![op.clone()]));
        if i + 1 < ops.len() {
            next.flatten();
        }
        prefixes.push(next);
    }

    chosen
        .into_iter()
        .map(|(id, tear)| {
            let copy = match tear {
                Tear::WholePrefix(count) => prefixes[count].fork(),
                Tear::Partial { idx, bytes, tail_first } => {
                    let copy = prefixes[idx].fork();
                    let partial = match &ops[idx] {
                        FileOp::Append(name, b) if tail_first => {
                            let mut data = Vec::with_capacity(b.len());
                            data.resize(bytes, 0);
                            data.extend_from_slice(&b[bytes..]);
                            Some(FileOp::Append(name.clone(), data.into()))
                        }
                        FileOp::Append(name, b) => Some(FileOp::Append(name.clone(), b.slice(..bytes))),
                        FileOp::Write(name, offset, b) if tail_first => {
                            Some(FileOp::Write(name.clone(), offset + bytes as u64, b.slice(bytes..)))
                        }
                        FileOp::Write(name, offset, b) => Some(FileOp::Write(name.clone(), *offset, b.slice(..bytes))),
                        _ => None,
                    };
                    if let Some(op) = partial {
                        ready(copy.apply(vec![op]));
                    }
                    copy
                }
            };
            (id, copy)
        })
        .collect()
}

/// Where the ops kept whole end: none, or each op that is not an append, just after it.
fn landed(ops: &[FileOp]) -> impl Iterator<Item = usize> + '_ {
    let barriers = ops.iter().enumerate().filter(|(_, op)| !matches!(op, FileOp::Append(..)));
    std::iter::once(0).chain(barriers.map(|(i, _)| i + 1))
}

/// Each file the appends at the start of `ops` add to, in order, with how much they add.
fn grown(ops: &[FileOp]) -> Vec<(&str, u64)> {
    let mut files: Vec<(&str, u64)> = Vec::new();
    for op in ops {
        let FileOp::Append(name, data) = op else { break };
        match files.iter_mut().find(|(file, _)| *file == name) {
            Some((_, len)) => *len += data.len() as u64,
            None => files.push((name, data.len() as u64)),
        }
    }
    files
}

/// How many ways the files can keep a part of what they grow by, or be left alone.
fn ends(files: &[(&str, u64)]) -> u64 {
    files.iter().map(|(_, len)| len.saturating_add(2)).fold(1, u64::saturating_mul)
}

/// A `MemoryFiles` call's result: ready at once.
fn ready<T>(mut future: FileFuture<T>) -> T {
    match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(out) => out.expect("files in memory"),
        Poll::Pending => panic!("files in memory waited"),
    }
}
