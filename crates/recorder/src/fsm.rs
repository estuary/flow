//! The recording half of Gazette's recovery log state machine: the `FSM` and
//! op framing of `go/gazette/consumer/recoverylog`. Playback, and so conflict
//! handling and hinted segments, is Go's alone.

use anyhow::Context;
use proto_gazette::recoverylog::{self, recorded_op};
use std::collections::{BTreeMap, BTreeSet};

/// State of a Go `Recorder` from which this one continues, as returned by its
/// `Export`.
#[derive(Debug, Clone)]
pub struct State {
    /// Hints of the Go Recorder, which also hold the recovery log to record.
    pub hints: recoverylog::FsmHints,
    /// Current paths of each live Fnode of `hints`, relative to the directory.
    pub links: BTreeMap<i64, Vec<String>>,
    /// Sequence number and checksum of the next operation.
    pub next_seq_no: i64,
    pub next_checksum: u32,
    /// Author of recorded operations.
    pub author: u32,
    /// Lower bound on the log offset of the next operation.
    pub write_head: i64,
}

/// Paths which are recorded as properties, by content, rather than as files.
/// RocksDB creates its database GUID by renaming a temporary file.
const PROPERTY_PATHS: &[&str] = &["/IDENTITY"];

pub fn is_property(path: &str) -> bool {
    PROPERTY_PATHS.contains(&path)
}

/// Fsm sequences the operations of a file system into frames of a recovery log,
/// and tracks the hints from which a Player rebuilds its files.
///
/// Operations have already happened when they're recorded. One which isn't
/// consistent with those before it means that the recording has diverged from
/// the files. It returns an error, after which the Fsm must not be used.
#[derive(Debug)]
pub struct Fsm {
    log: String,
    author: u32,
    write_head: i64,
    next_seq_no: i64,
    next_checksum: u32,
    nodes: BTreeMap<i64, Node>,
    links: BTreeMap<String, i64>,
    properties: BTreeMap<String, String>,
}

#[derive(Debug)]
struct Node {
    links: BTreeSet<String>,
    /// Ordered segments of the log which hold the Fnode's operations.
    segments: Vec<recoverylog::Segment>,
}

impl Fsm {
    pub fn new(state: State) -> anyhow::Result<Self> {
        let State {
            hints,
            links: mut node_links,
            next_seq_no,
            next_checksum,
            author,
            write_head,
        } = state;

        let recoverylog::FsmHints {
            log,
            live_nodes,
            properties,
        } = hints;

        let mut nodes = BTreeMap::new();
        let mut links = BTreeMap::new();

        for recoverylog::FnodeSegments {
            fnode,
            mut segments,
        } in live_nodes
        {
            let paths: BTreeSet<String> = node_links
                .remove(&fnode)
                .with_context(|| format!("live fnode {fnode} has no links"))?
                .into_iter()
                .collect();

            for path in &paths {
                if let Some(other) = links.insert(path.clone(), fnode) {
                    anyhow::bail!("fnodes {other} and {fnode} are both linked at {path:?}");
                }
            }
            for segment in &mut segments {
                if segment.log.is_empty() {
                    segment.log = log.clone(); // Hints elide their own log.
                }
            }
            nodes.insert(
                fnode,
                Node {
                    links: paths,
                    segments,
                },
            );
        }
        anyhow::ensure!(
            node_links.is_empty(),
            "links are of fnodes which aren't live: {node_links:?}"
        );

        Ok(Self {
            log,
            author,
            write_head,
            next_seq_no,
            next_checksum,
            nodes,
            links,
            properties: properties
                .into_iter()
                .map(|property| (property.path, property.content))
                .collect(),
        })
    }

    /// Raise the lower bound on the offsets of further operations, which
    /// tightens the segments of log that hints ask a Player to read.
    pub fn set_write_head(&mut self, write_head: i64) {
        self.write_head = self.write_head.max(write_head);
    }

    /// Record the creation or truncation of the file at `path`,
    /// and return its Fnode.
    pub fn create(&mut self, path: String, out: &mut bytes::BytesMut) -> anyhow::Result<i64> {
        anyhow::ensure!(!is_property(&path), "create of property path {path:?}");

        // Truncate by unlinking the current file.
        if self.links.contains_key(&path) {
            self.unlink(&path, out)?;
        }

        // An Fnode is the sequence number of the operation which created it.
        let fnode = self.next_seq_no;
        self.nodes.insert(
            fnode,
            Node {
                links: BTreeSet::from([path.clone()]),
                segments: Vec::new(),
            },
        );
        self.links.insert(path.clone(), fnode);

        self.sequence(
            Some(fnode),
            recoverylog::RecordedOp {
                create: Some(recorded_op::Create { path }),
                ..Default::default()
            },
            out,
        );
        Ok(fnode)
    }

    /// Record a write of `data` at `offset` of `fnode`.
    pub fn write(
        &mut self,
        fnode: i64,
        offset: i64,
        data: &[u8],
        out: &mut bytes::BytesMut,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.nodes.contains_key(&fnode),
            "write of fnode {fnode}, which isn't live"
        );
        self.sequence(
            Some(fnode),
            recoverylog::RecordedOp {
                write: Some(recorded_op::Write {
                    fnode,
                    offset,
                    length: data.len() as i64,
                }),
                ..Default::default()
            },
            out,
        );
        out.extend_from_slice(data);
        Ok(())
    }

    /// Record a hard link of the file at `src` to `target`.
    pub fn link(
        &mut self,
        src: &str,
        target: String,
        out: &mut bytes::BytesMut,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!is_property(&target), "link of property path {target:?}");
        self.link_fnode(self.fnode(src)?, target, out)
    }

    /// Record a rename of the file at `src` to `target`, which it replaces.
    /// `property` is the file's content if `is_property(target)`.
    pub fn rename(
        &mut self,
        src: &str,
        target: String,
        property: Option<String>,
        out: &mut bytes::BytesMut,
    ) -> anyhow::Result<()> {
        let fnode = self.fnode(src)?;

        if self.links.contains_key(&target) {
            self.unlink(&target, out)?;
        }
        if let Some(content) = property {
            self.sequence(
                None,
                recoverylog::RecordedOp {
                    property: Some(recoverylog::Property {
                        path: target.clone(),
                        content: content.clone(),
                    }),
                    ..Default::default()
                },
                out,
            );
            self.properties.insert(target, content);
        } else {
            self.link_fnode(fnode, target, out)?;
        }
        self.unlink(src, out)
    }

    /// Record the removal of `path`. Its file is live while other links remain.
    pub fn unlink(&mut self, path: &str, out: &mut bytes::BytesMut) -> anyhow::Result<()> {
        let fnode = self.fnode(path)?;

        self.sequence(
            Some(fnode),
            recoverylog::RecordedOp {
                unlink: Some(recorded_op::Link {
                    fnode,
                    path: path.to_string(),
                }),
                ..Default::default()
            },
            out,
        );
        self.links.remove(path);

        let node = self.nodes.get_mut(&fnode).expect("linked fnode is live");
        node.links.remove(path);
        if node.links.is_empty() {
            self.nodes.remove(&fnode);
        }
        Ok(())
    }

    /// Hints from which a Player rebuilds the current files.
    pub fn hints(&self) -> recoverylog::FsmHints {
        recoverylog::FsmHints {
            log: self.log.clone(),
            live_nodes: self
                .nodes
                .iter()
                .map(|(fnode, node)| {
                    let mut segments = node.segments.clone();
                    for segment in &mut segments {
                        if segment.log == self.log {
                            segment.log.clear(); // Implied by the log of the hints.
                        }
                    }
                    recoverylog::FnodeSegments {
                        fnode: *fnode,
                        segments,
                    }
                })
                .collect(),
            properties: self
                .properties
                .iter()
                .map(|(path, content)| recoverylog::Property {
                    path: path.clone(),
                    content: content.clone(),
                })
                .collect(),
        }
    }

    fn fnode(&self, path: &str) -> anyhow::Result<i64> {
        self.links
            .get(path)
            .copied()
            .with_context(|| format!("no recorded file is at {path:?}"))
    }

    fn link_fnode(
        &mut self,
        fnode: i64,
        path: String,
        out: &mut bytes::BytesMut,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.links.contains_key(&path) && !self.properties.contains_key(&path),
            "link target {path:?} already exists"
        );
        let node = self
            .nodes
            .get_mut(&fnode)
            .with_context(|| format!("link of fnode {fnode}, which isn't live"))?;

        node.links.insert(path.clone());
        self.links.insert(path.clone(), fnode);

        self.sequence(
            Some(fnode),
            recoverylog::RecordedOp {
                link: Some(recorded_op::Link { fnode, path }),
                ..Default::default()
            },
            out,
        );
        Ok(())
    }

    /// Frame `op` into `out` as the next of the log, and extend the segments
    /// of the live `fnode` it's of.
    fn sequence(
        &mut self,
        fnode: Option<i64>,
        op: recoverylog::RecordedOp,
        out: &mut bytes::BytesMut,
    ) {
        let (seq_no, checksum) = (self.next_seq_no, self.next_checksum);
        let frame = out.len();

        proto_gazette::fixed_framing::encode(
            &recoverylog::RecordedOp {
                seq_no,
                checksum,
                author: self.author,
                ..op
            },
            out,
        );
        self.next_seq_no += 1;
        // The checksum chains the payload of each frame, but not written data.
        self.next_checksum = crc32c::crc32c_append(
            checksum,
            &out[frame + proto_gazette::fixed_framing::HEADER_LEN..],
        );

        let Some(fnode) = fnode else { return };
        let node = self.nodes.get_mut(&fnode).expect("op is of a live fnode");

        match node.segments.last_mut() {
            Some(last) if last.author == self.author && last.log == self.log => {
                last.last_seq_no = seq_no;
                last.last_offset = 0; // Unknown: only a Player knows offsets.
            }
            _ => node.segments.push(recoverylog::Segment {
                author: self.author,
                first_seq_no: seq_no,
                first_offset: self.write_head,
                first_checksum: checksum,
                last_seq_no: seq_no,
                last_offset: 0,
                log: self.log.clone(),
            }),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// An Fsm of the live files `/a` and `/b`, which is linked at `/c` also.
    fn fixture() -> anyhow::Result<Fsm> {
        let live_nodes = [2, 5]
            .map(|fnode| recoverylog::FnodeSegments {
                fnode,
                segments: vec![recoverylog::Segment {
                    author: 1111,
                    first_seq_no: fnode,
                    last_seq_no: fnode + 1,
                    ..Default::default()
                }],
            })
            .to_vec();

        Fsm::new(State {
            hints: recoverylog::FsmHints {
                log: "recovery/acmeCo/task".to_string(),
                live_nodes,
                properties: vec![recoverylog::Property {
                    path: "/IDENTITY".to_string(),
                    content: "an-id".to_string(),
                }],
            },
            links: BTreeMap::from([
                (2, vec!["/a".to_string()]),
                (5, vec!["/b".to_string(), "/c".to_string()]),
            ]),
            next_seq_no: 8,
            next_checksum: 0xfeed,
            author: 2222,
            write_head: 100,
        })
    }

    #[test]
    fn operations_extend_hints() {
        let (mut fsm, out) = (fixture().unwrap(), &mut bytes::BytesMut::new());

        fsm.write(2, 0, b"hello", out).unwrap();
        fsm.set_write_head(200);
        fsm.set_write_head(150); // Doesn't go backwards.
        fsm.write(2, 5, b" world", out).unwrap();
        fsm.unlink("/b", out).unwrap(); // Still live, at "/c".
        fsm.rename("/c", "/d".to_string(), None, out).unwrap();
        assert_eq!(fsm.create("/e".to_string(), out).unwrap(), 13);
        assert_eq!(fsm.create("/e".to_string(), out).unwrap(), 15);
        fsm.rename("/e", "/IDENTITY".to_string(), Some("new".to_string()), out)
            .unwrap();

        insta::assert_json_snapshot!(fsm.hints());
    }

    #[test]
    fn inconsistent_operations_are_errors() {
        type Op = fn(&mut Fsm, &mut bytes::BytesMut) -> anyhow::Result<()>;
        let cases: [Op; 8] = [
            |fsm, out| fsm.write(3, 0, b"data", out),
            |fsm, out| fsm.unlink("/missing", out),
            |fsm, out| fsm.link("/missing", "/new".to_string(), out),
            |fsm, out| fsm.link("/a", "/b".to_string(), out),
            |fsm, out| fsm.link("/a", "/IDENTITY".to_string(), out),
            |fsm, out| fsm.rename("/missing", "/new".to_string(), None, out),
            |fsm, out| fsm.rename("/a", "/a".to_string(), None, out),
            |fsm, out| fsm.create("/IDENTITY".to_string(), out).map(|_| ()),
        ];
        let outcomes = cases.map(|op| {
            op(&mut fixture().unwrap(), &mut bytes::BytesMut::new())
                .unwrap_err()
                .to_string()
        });
        insta::assert_debug_snapshot!(outcomes);
    }
}
