//! The view a node keeps across its restarts, [`ClusterConfig::view_store`](crate::ClusterConfig::view_store): a node
//! that restarts cut from its discovery starts from it, frozen, rather than with no peer at all.

use std::sync::Arc;
use std::time::Duration;

use axon::files::{FileOp, Files, crc32};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::discovery::{NodeRecord, check_nodes};
use crate::membership::{MemberChange, Membership, MembershipEvent, View};
use crate::seed::{get_record, put_record};
use crate::wire::take;

/// The file's name in the store.
const FILE: &str = "view";
const MAGIC: &[u8; 4] = b"AXVW";
const VERSION_V1: u16 = 1;
const VERSION: u16 = 2;

/// `"AXVW" | version u16 (2) | revision u64 | count u32 | record* | written_ms u64 | crc32`, each record as the seed
/// protocol encodes it. Placing `written_ms` after the records keeps `revision` at bytes `6..14` as in v1.
fn encode(view: &View, written_ms: u64) -> Bytes {
    let mut out = BytesMut::new();
    out.put_slice(MAGIC);
    out.put_u16(VERSION);
    out.put_u64(view.revision);
    out.put_u32(view.members.len() as u32);
    for member in &view.members {
        put_record(&mut out, &member.record);
    }
    out.put_u64(written_ms);
    let crc = crc32(&out);
    out.put_u32(crc);
    out.freeze()
}

/// The optional write timestamp (`None` for legacy v1 files) and records, or `None` for a file torn, corrupt or of an
/// unknown version. The revision is for whoever reads the file: the provider's may have moved anywhere since it was
/// written.
fn decode(file: Vec<u8>) -> Option<(Option<u64>, Vec<NodeRecord>)> {
    let mut body = Bytes::from(file);
    let crc = body.split_off(body.len().checked_sub(4)?);
    if crc32(&body).to_be_bytes() != crc[..] || take(&mut body, 4)? != MAGIC[..] {
        return None;
    }
    let version = take(&mut body, 2)?.get_u16();
    if version != VERSION_V1 && version != VERSION {
        return None;
    }
    let _revision = take(&mut body, 8)?;
    let count = take(&mut body, 4)?.get_u32();
    let records = (0..count).map(|_| get_record(&mut body)).collect::<Option<Vec<_>>>()?;
    let written_ms = match version {
        VERSION_V1 => None,
        VERSION => Some(take(&mut body, 8)?.get_u64()),
        _ => return None,
    };
    body.is_empty().then_some((written_ms, records))
}

/// The records of the view `files` holds, but `own`'s: they are its old boots. `None` when there is no such file,
/// it does not read, or `max_age` is set and the cached view is older than `max_age` (or lacks a timestamp).
pub(crate) async fn load(
    files: &dyn Files,
    own: &str,
    max_age: Option<Duration>,
    now_ms: u64,
) -> Option<Vec<NodeRecord>> {
    let (written_ms, mut nodes) = decode(files.read(FILE).await.ok()?)?;
    if let Some(limit) = max_age {
        let written = written_ms?;
        if now_ms.saturating_sub(written) > limit.as_millis() as u64 {
            return None;
        }
    }
    nodes.retain(|node| node.id != own);
    check_nodes(&mut nodes).ok()?;
    Some(nodes)
}

/// Writes each live view `membership` moves to, at most once per `every`, until it closes. A write that fails is
/// tried again at the next change.
pub(crate) async fn keep(files: Arc<dyn Files>, membership: Arc<Membership>, every: Duration) {
    let (mut events, mut written) = (membership.subscribe(), None);
    while let Some(event) = events.next().await {
        // Reachability is not in the file. No change at all is a view gone live again, after a cached one too: written.
        let reach = |c: &MemberChange| matches!(c, MemberChange::Reachable(_) | MemberChange::Unreachable(_));
        if let MembershipEvent::Changes { changes, .. } = &event
            && !changes.is_empty()
            && changes.iter().all(reach)
        {
            continue;
        }
        let view = membership.view();
        // A change that came while the last was written or waited is in this view already.
        if view.stale.is_some() || written == Some(view.sequence) {
            continue;
        }
        let now_ms = axon::trace::unix_micros() / 1000;
        if files.apply(vec![FileOp::Replace(FILE.into(), encode(&view, now_ms))]).await.is_ok() {
            written = Some(view.sequence);
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::Member;

    fn sample_record(id: &str) -> NodeRecord {
        NodeRecord {
            id: id.into(),
            incarnation: 7,
            address: ([10, 0, 0, 1], 7000).into(),
            metadata: [("axon.kinds".to_owned(), "counter/1".to_owned())].into(),
            version: 2,
        }
    }

    #[test]
    fn a_view_reads_back_and_a_flipped_byte_or_a_torn_tail_does_not() {
        let members = ["a", "b"].map(|id| Member { record: sample_record(id), reachable: true }).into();
        let file = encode(&View { revision: 9, members, ..View::default() }, 123_456);
        assert_eq!((&file[..6], u64::from_be_bytes(file[6..14].try_into().unwrap())), (&b"AXVW\0\x02"[..], 9));
        assert_eq!(decode(file.to_vec()), Some((Some(123_456), vec![sample_record("a"), sample_record("b")])));
        for at in 0..file.len() {
            let mut flipped = file.to_vec();
            flipped[at] ^= 1;
            assert_eq!(decode(flipped), None, "byte {at}");
            assert_eq!(decode(file[..at].to_vec()), None, "{at} bytes");
        }
    }

    #[test]
    fn legacy_v1_view_file_still_decodes_and_max_age_rejects_expired_views() {
        let mut v1 = BytesMut::new();
        v1.put_slice(MAGIC);
        v1.put_u16(VERSION_V1);
        v1.put_u64(4);
        v1.put_u32(1);
        put_record(&mut v1, &sample_record("a"));
        let crc = crc32(&v1);
        v1.put_u32(crc);
        assert_eq!(decode(v1.to_vec()), Some((None, vec![sample_record("a")])));

        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let files = axon::files::MemoryFiles::new();
        let members = ["a", "b"].map(|id| Member { record: sample_record(id), reachable: true }).into();
        let view = View { revision: 9, members, ..View::default() };
        rt.block_on(async {
            files.apply(vec![FileOp::Replace(FILE.into(), encode(&view, 1_000))]).await.unwrap();
            // Within max_age: accepted.
            let fresh = load(&files, "a", Some(Duration::from_secs(10)), 10_500).await;
            assert_eq!(fresh, Some(vec![sample_record("b")]));
            // Past max_age: rejected.
            let stale = load(&files, "a", Some(Duration::from_secs(10)), 11_001).await;
            assert_eq!(stale, None);
            // Without max_age: accepted regardless of age.
            let unlimited = load(&files, "a", None, 999_999).await;
            assert_eq!(unlimited, Some(vec![sample_record("b")]));
            // Legacy v1 file accepted without max_age, rejected when max_age is enforced.
            files.apply(vec![FileOp::Replace(FILE.into(), v1.freeze())]).await.unwrap();
            assert_eq!(load(&files, "b", None, 10_000).await, Some(vec![sample_record("a")]));
            assert_eq!(load(&files, "b", Some(Duration::from_secs(10)), 10_000).await, None);
        });
    }
}
