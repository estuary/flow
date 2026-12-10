//! Flatten OCI image layers into one root filesystem directory.
//!
//! Layers apply in order, with containerd's semantics:
//! - An entry's parent path resolves symlinks as though the root were `/`, so
//!   no entry lands outside it.
//! - An entry replaces whatever is at its path, except that a directory over
//!   a directory updates its mode.
//! - `.wh.<name>` deletes `<name>` from lower layers. `.wh..wh..opq` deletes
//!   everything of lower layers within its directory. Neither deletes what
//!   its own layer writes, whatever their order within the layer.
//!
//! Ownership is ignored, as the sandbox maps a single user who owns all of it.
//! Setuid and setgid bits are dropped, device nodes and FIFOs are skipped, and
//! directories are made owner-writable so a cached root can be deleted.

use anyhow::Context;
use std::collections::BTreeSet;
use std::io::{BufRead, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

const WHITEOUT_PREFIX: &str = ".wh.";
const OPAQUE_WHITEOUT: &str = ".wh..wh..opq";
/// Symlinks followed in resolving one path, as Linux's `MAXSYMLINKS`.
const MAX_SYMLINK_HOPS: usize = 40;

/// Apply one layer, which may be gzip or zstd compressed, onto `root`.
pub(crate) fn apply_layer(root: &Path, layer: impl Read) -> anyhow::Result<()> {
    let mut layer = std::io::BufReader::new(layer);
    let magic = layer.fill_buf().context("reading layer")?;

    let decoded: Box<dyn Read> = if magic.starts_with(&[0x1f, 0x8b]) {
        Box::new(flate2::read::MultiGzDecoder::new(layer))
    } else if magic.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        Box::new(zstd::stream::read::Decoder::with_buffer(layer).context("reading zstd layer")?)
    } else {
        Box::new(layer)
    };

    let mut archive = tar::Archive::new(decoded);
    // Paths written by this layer, which its whiteouts must spare.
    let mut written = BTreeSet::new();

    for entry in archive.entries().context("reading layer entries")? {
        let entry = entry.context("reading layer entry")?;
        let name = entry
            .path()
            .context("reading layer entry path")?
            .into_owned();
        apply_entry(root, entry, &mut written)
            .with_context(|| format!("applying layer entry {}", name.display()))?;
    }
    Ok(())
}

/// Create the paths a sandbox mounts over, which bwrap can't create within a
/// read-only root. Host files bound over `/etc` must land on regular files
/// rather than on symlinks, which would resolve within the sandbox.
///
/// An `/etc` which isn't a directory is refused. Replacing it would hide the
/// image's configuration, and no connector image has one.
pub(crate) fn prepare_mount_points(root: &Path) -> anyhow::Result<()> {
    if std::fs::symlink_metadata(root.join("etc")).is_ok_and(|meta| !meta.is_dir()) {
        anyhow::bail!("the image's /etc is not a directory");
    }
    for dir in ["connector-mount", "dev", "etc", "proc", "tmp"] {
        let path = root.join(dir);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_dir() => continue,
            Ok(_) => remove(&path, false)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            Err(err) => return Err(err).with_context(|| format!("inspecting {}", path.display())),
        }
        std::fs::create_dir(&path).with_context(|| format!("creating {}", path.display()))?;
        set_mode(&path, 0o755)?;
    }
    for file in ["etc/hosts", "etc/resolv.conf"] {
        let path = root.join(file);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => continue,
            Ok(meta) => remove(&path, meta.is_dir())?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            Err(err) => return Err(err).with_context(|| format!("inspecting {}", path.display())),
        }
        std::fs::write(&path, b"").with_context(|| format!("creating {}", path.display()))?;
        set_mode(&path, 0o644)?;
    }
    Ok(())
}

fn apply_entry<R: Read>(
    root: &Path,
    mut entry: tar::Entry<'_, R>,
    written: &mut BTreeSet<PathBuf>,
) -> anyhow::Result<()> {
    let Some((parent, base)) = split_entry_path(&entry.path()?) else {
        return Ok(()); // The root itself.
    };
    let parent = resolve_within(root, &parent)?;
    create_parents(root, &parent)?;

    let base = base.to_str().context("entry name is not UTF-8")?;
    if base == OPAQUE_WHITEOUT {
        return clear_lower(&parent, written);
    }
    if let Some(hidden) = base.strip_prefix(WHITEOUT_PREFIX) {
        // An empty name, `.`, or `..` would name `parent` or its parent.
        let mut components = Path::new(hidden).components();
        let (Some(Component::Normal(_)), None) = (components.next(), components.next()) else {
            anyhow::bail!("whiteout doesn't name a file");
        };
        return remove_lower(&parent.join(hidden), written);
    }

    let kind = entry.header().entry_type();
    let path = parent.join(base);

    if matches!(
        kind,
        tar::EntryType::Char | tar::EntryType::Block | tar::EntryType::Fifo
    ) {
        tracing::debug!(path = %path.display(), ?kind, "skipping special file of image layer");
        return Ok(());
    }

    let existing = match std::fs::symlink_metadata(&path) {
        Ok(meta) => Some(meta),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err.into()),
    };
    if let Some(meta) = &existing {
        if !(meta.is_dir() && kind == tar::EntryType::Directory) {
            remove(&path, meta.is_dir())?;
        }
    }
    let mode = entry.header().mode().context("reading entry mode")? & 0o1777;

    match kind {
        tar::EntryType::Directory => {
            if existing.as_ref().is_none_or(|meta| !meta.is_dir()) {
                std::fs::create_dir(&path)?;
            }
            set_mode(&path, mode | 0o700)?;
        }
        tar::EntryType::Regular | tar::EntryType::Continuous => {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
            std::io::copy(&mut entry, &mut file)?;
            set_mode(&path, mode)?;
        }
        tar::EntryType::Symlink => {
            let target = entry.link_name()?.context("symlink has no target")?;
            std::os::unix::fs::symlink(&target, &path)?;
        }
        tar::EntryType::Link => {
            let target = entry.link_name()?.context("hardlink has no target")?;
            let Some((target_parent, target_base)) = split_entry_path(&target) else {
                anyhow::bail!("hardlink targets the root");
            };
            let target = resolve_within(root, &target_parent)?.join(target_base);
            std::fs::hard_link(&target, &path)
                .with_context(|| format!("linking to {}", target.display()))?;
        }
        other => {
            tracing::debug!(path = %path.display(), ?other, "skipping unsupported entry of image layer");
            return Ok(());
        }
    }
    _ = written.insert(path);
    Ok(())
}

/// Split a tar entry path into its parent components and final name,
/// or `None` if it names the root.
fn split_entry_path(path: &Path) -> Option<(PathBuf, PathBuf)> {
    let mut parts: Vec<_> = path
        .components()
        .filter(|c| {
            !matches!(
                c,
                Component::RootDir | Component::CurDir | Component::Prefix(_)
            )
        })
        .collect();

    // A trailing `..` names a directory, which `resolve_within` locates.
    let last = parts.pop()?;
    let Component::Normal(base) = last else {
        return None;
    };
    Some((parts.iter().collect(), PathBuf::from(base)))
}

/// Resolve the relative `path` to a host path beneath `root`, following
/// symlinks as though `root` were `/`. Components which don't exist are
/// taken as they are.
fn resolve_within(root: &Path, path: &Path) -> anyhow::Result<PathBuf> {
    let mut resolved = PathBuf::new();
    let mut pending: std::collections::VecDeque<std::ffi::OsString> = path
        .components()
        .map(|c| c.as_os_str().to_owned())
        .collect();
    let mut hops = 0;

    while let Some(part) = pending.pop_front() {
        match Path::new(&part).components().next() {
            None | Some(Component::CurDir) | Some(Component::RootDir) => continue,
            Some(Component::ParentDir) => {
                resolved.pop();
                continue;
            }
            Some(Component::Prefix(_)) | Some(Component::Normal(_)) => (),
        }
        let candidate = root.join(&resolved).join(&part);

        let target = match std::fs::symlink_metadata(&candidate) {
            Ok(meta) if meta.file_type().is_symlink() => std::fs::read_link(&candidate)?,
            Ok(_) => {
                resolved.push(part);
                continue;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                resolved.push(part);
                continue;
            }
            Err(err) => return Err(err.into()),
        };

        hops += 1;
        if hops > MAX_SYMLINK_HOPS {
            anyhow::bail!("too many levels of symlinks resolving {}", path.display());
        }
        if target.is_absolute() {
            resolved.clear();
        }
        for (index, component) in target.components().enumerate() {
            pending.insert(index, component.as_os_str().to_owned());
        }
    }
    Ok(root.join(resolved))
}

/// Create the directories of resolved `path` beneath `root` which don't
/// exist, with mode 0755 as Docker gives a layer's implicit parents.
fn create_parents(root: &Path, path: &Path) -> anyhow::Result<()> {
    let mut dir = root.to_path_buf();
    for component in path
        .strip_prefix(root)
        .expect("path is resolved within root")
        .components()
    {
        dir.push(component);
        match std::fs::create_dir(&dir) {
            Ok(()) => set_mode(&dir, 0o755)?,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(err) => return Err(err).with_context(|| format!("creating {}", dir.display())),
        }
    }
    Ok(())
}

/// Remove `path` as lower layers left it, sparing whatever this layer wrote
/// at or beneath it.
fn remove_lower(path: &Path, written: &BTreeSet<PathBuf>) -> anyhow::Result<()> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    // `written` orders the paths beneath `path` directly after it.
    let spared = written
        .range(path.to_path_buf()..)
        .next()
        .is_some_and(|w| w.starts_with(path));

    if !spared {
        remove(path, meta.is_dir())
    } else if meta.is_dir() {
        clear_lower(path, written)
    } else {
        Ok(())
    }
}

/// Remove everything within `dir` as lower layers left it, sparing whatever
/// this layer wrote.
fn clear_lower(dir: &Path, written: &BTreeSet<PathBuf>) -> anyhow::Result<()> {
    let children = match std::fs::read_dir(dir) {
        Ok(children) => children,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    for child in children {
        remove_lower(&child?.path(), written)?;
    }
    Ok(())
}

fn remove(path: &Path, is_dir: bool) -> anyhow::Result<()> {
    if is_dir {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
    .with_context(|| format!("removing {}", path.display()))
}

fn set_mode(path: &Path, mode: u32) -> anyhow::Result<()> {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .with_context(|| format!("setting mode of {}", path.display()))
}

#[cfg(test)]
mod test {
    use super::apply_layer;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    enum Entry<'a> {
        Dir(&'a str, u32),
        File(&'a str, u32, &'a str),
        Symlink(&'a str, &'a str),
        Hardlink(&'a str, &'a str),
        Fifo(&'a str),
    }

    fn layer(entries: &[Entry]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());

        for entry in entries {
            let mut header = tar::Header::new_gnu();
            let (path, data): (&str, &[u8]) = match entry {
                Entry::Dir(path, mode) => {
                    header.set_entry_type(tar::EntryType::Directory);
                    header.set_mode(*mode);
                    (path, &[])
                }
                Entry::File(path, mode, content) => {
                    header.set_entry_type(tar::EntryType::Regular);
                    header.set_mode(*mode);
                    (path, content.as_bytes())
                }
                Entry::Symlink(path, target) | Entry::Hardlink(path, target) => {
                    header.set_entry_type(if matches!(entry, Entry::Symlink(..)) {
                        tar::EntryType::Symlink
                    } else {
                        tar::EntryType::Link
                    });
                    header.set_mode(0o777);
                    header.set_size(0);
                    // A target which outgrows the header, such as one within
                    // a deep `TMPDIR`, needs a GNU long-link entry.
                    if target.len() >= header.as_old().linkname.len() {
                        builder.append_link(&mut header, path, target).unwrap();
                        continue;
                    }
                    // `set_link_name` refuses `..`, which layers may still carry.
                    let name = &mut header.as_old_mut().linkname;
                    name[..target.len()].copy_from_slice(target.as_bytes());
                    (path, &[])
                }
                Entry::Fifo(path) => {
                    header.set_entry_type(tar::EntryType::Fifo);
                    header.set_mode(0o644);
                    (path, &[])
                }
            };
            header.set_size(data.len() as u64);
            // `append_data` refuses `..`, which layers may still carry.
            let name = &mut header.as_old_mut().name;
            name[..path.len()].copy_from_slice(path.as_bytes());
            header.set_cksum();
            builder.append(&header, data).unwrap();
        }
        builder.into_inner().unwrap()
    }

    /// Render the tree under `root` as one line per path.
    fn listing(root: &Path) -> String {
        use std::os::unix::fs::MetadataExt;

        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for child in std::fs::read_dir(&dir).unwrap() {
                let path = child.unwrap().path();
                let meta = std::fs::symlink_metadata(&path).unwrap();
                let rel = path.strip_prefix(root).unwrap().display().to_string();
                let mode = meta.permissions().mode() & 0o7777;

                out.push(if meta.file_type().is_symlink() {
                    format!("{rel} -> {}", std::fs::read_link(&path).unwrap().display())
                } else if meta.is_dir() {
                    stack.push(path);
                    format!("{rel}/ {mode:o}")
                } else {
                    format!(
                        "{rel} {mode:o} links={} {:?}",
                        meta.nlink(),
                        std::fs::read_to_string(&path).unwrap()
                    )
                });
            }
        }
        out.sort();
        out.join("\n")
    }

    fn flatten(layers: &[Vec<u8>]) -> String {
        let root = tempfile::tempdir().unwrap();
        for layer in layers {
            apply_layer(root.path(), layer.as_slice()).unwrap();
        }
        listing(root.path())
    }

    #[test]
    fn applies_files_links_and_modes() {
        use Entry::*;

        insta::assert_snapshot!(flatten(&[layer(&[
            Dir("./", 0o755),
            Dir("./usr/", 0o555),
            Dir("./usr/bin/", 0o755),
            File("./usr/bin/tool", 0o6755, "tool"),
            Hardlink("./usr/bin/alias", "./usr/bin/tool"),
            Symlink("./bin", "usr/bin"),
            Fifo("./usr/fifo"),
            File("etc/private", 0o600, "secret"),
        ])]), @r#"
        bin -> usr/bin
        etc/ 755
        etc/private 600 links=1 "secret"
        usr/ 755
        usr/bin/ 755
        usr/bin/alias 755 links=2 "tool"
        usr/bin/tool 755 links=2 "tool"
        "#);
    }

    #[test]
    fn applies_whiteouts_and_opaque_directories() {
        use Entry::*;

        insta::assert_snapshot!(flatten(&[
            layer(&[
                Dir("a/", 0o755),
                File("a/one", 0o644, "1"),
                File("a/two", 0o644, "2"),
                Dir("b/", 0o755),
                File("b/lower", 0o644, "lower"),
                Dir("b/sub/", 0o755),
                File("b/sub/deep", 0o644, "deep"),
                Dir("c/", 0o755),
                File("c/gone", 0o644, "gone"),
            ]),
            layer(&[
                File("a/.wh.one", 0o644, ""),
                File("b/.wh..wh..opq", 0o644, ""),
                File("b/upper", 0o644, "upper"),
                File(".wh.c", 0o644, ""),
                File(".wh.never-existed", 0o644, ""),
            ]),
        ]), @r#"
        a/ 755
        a/two 644 links=1 "2"
        b/ 755
        b/upper 644 links=1 "upper"
        "#);
    }

    #[test]
    fn spares_entries_written_ahead_of_whiteouts() {
        use Entry::*;

        insta::assert_snapshot!(flatten(&[
            layer(&[
                File("file", 0o644, "lower"),
                Dir("dir/", 0o755),
                File("dir/stale", 0o644, "stale"),
                Dir("opaque/", 0o755),
                File("opaque/stale", 0o644, "stale"),
                Dir("opaque/sub/", 0o755),
                File("opaque/sub/stale", 0o644, "stale"),
            ]),
            layer(&[
                File("file", 0o644, "upper"),
                File(".wh.file", 0o644, ""),
                File("dir/fresh", 0o644, "fresh"),
                File(".wh.dir", 0o644, ""),
                File("opaque/sub/fresh", 0o644, "fresh"),
                File("opaque/.wh..wh..opq", 0o644, ""),
            ]),
        ]), @r#"
        dir/ 755
        dir/fresh 644 links=1 "fresh"
        file 644 links=1 "upper"
        opaque/ 755
        opaque/sub/ 755
        opaque/sub/fresh 644 links=1 "fresh"
        "#);
    }

    #[test]
    fn refuses_whiteouts_of_no_file() {
        use Entry::*;

        let errors = ["sub/.wh.", "sub/.wh..", "sub/.wh..."].map(|path| {
            let root = tempfile::tempdir().unwrap();
            let layer = layer(&[File(path, 0o644, "")]);
            format!(
                "{:#}",
                apply_layer(root.path(), layer.as_slice()).unwrap_err()
            )
        });
        insta::assert_debug_snapshot!(errors, @r#"
        [
            "applying layer entry sub/.wh.: whiteout doesn't name a file",
            "applying layer entry sub/.wh..: whiteout doesn't name a file",
            "applying layer entry sub/.wh...: whiteout doesn't name a file",
        ]
        "#);
    }

    #[test]
    fn replaces_entries_of_another_type() {
        use Entry::*;

        insta::assert_snapshot!(flatten(&[
            layer(&[
                Dir("was-dir/", 0o755),
                File("was-dir/child", 0o644, "child"),
                File("was-file", 0o644, "file"),
                Dir("dir/", 0o700),
                File("dir/kept", 0o644, "kept"),
            ]),
            layer(&[
                File("was-dir", 0o644, "now a file"),
                Dir("was-file/", 0o755),
                // A directory over a directory keeps its contents.
                Dir("dir/", 0o755),
            ]),
        ]), @r#"
        dir/ 755
        dir/kept 644 links=1 "kept"
        was-dir 644 links=1 "now a file"
        was-file/ 755
        "#);
    }

    #[test]
    fn keeps_entries_within_the_root() {
        use Entry::*;

        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let outside_path = outside.path().to_str().unwrap();

        for layer in [
            layer(&[
                // An absolute symlink escaping the root, and a relative one.
                Symlink("abs", outside_path),
                Symlink("rel", "../../../../.."),
                // A merged-/usr link, through which later layers write.
                Dir("usr/lib/", 0o755),
                Symlink("lib", "usr/lib"),
            ]),
            layer(&[
                File("abs/through-abs", 0o644, "abs"),
                File("rel/through-rel", 0o644, "rel"),
                File("../../dotdot", 0o644, "dotdot"),
                File("lib/libfoo.so", 0o644, "foo"),
                Hardlink("lib/libbar.so", "/abs/through-abs"),
            ]),
        ] {
            apply_layer(root.path(), layer.as_slice()).unwrap();
        }

        assert_eq!(listing(outside.path()), "");

        // The absolute link resolves to `<outside>` within the root. Its
        // ancestors there depend on the host's temporary directory, and are
        // left out.
        let outside_rel = outside_path.trim_start_matches('/');
        let ancestors: Vec<String> = Path::new(outside_rel)
            .ancestors()
            .skip(1)
            .filter(|dir| !dir.as_os_str().is_empty())
            .map(|dir| format!("{}/ 755", dir.display()))
            .collect();
        let mut lines: Vec<String> = listing(root.path())
            .lines()
            .filter(|line| !ancestors.iter().any(|dir| dir == line))
            .map(|line| {
                line.replace(outside_path, "<outside>")
                    .replace(outside_rel, "<outside>")
            })
            .collect();
        lines.sort();

        insta::assert_snapshot!(lines.join("\n"), @r#"
        <outside>/ 755
        <outside>/through-abs 644 links=2 "abs"
        abs -> <outside>
        dotdot 644 links=1 "dotdot"
        lib -> usr/lib
        rel -> ../../../../..
        through-rel 644 links=1 "rel"
        usr/ 755
        usr/lib/ 755
        usr/lib/libbar.so 644 links=2 "abs"
        usr/lib/libfoo.so 644 links=1 "foo"
        "#);
    }

    #[test]
    fn decompresses_gzip_and_zstd_layers() {
        use std::io::Write;
        let tar = layer(&[Entry::File("file", 0o644, "content")]);

        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(&tar).unwrap();
        let gzip = gzip.finish().unwrap();
        let zstd = zstd::encode_all(tar.as_slice(), 1).unwrap();

        for layer in [tar, gzip, zstd] {
            assert_eq!(flatten(&[layer]), r#"file 644 links=1 "content""#);
        }
    }

    #[test]
    fn refuses_an_etc_which_is_not_a_directory() {
        let root = tempfile::tempdir().unwrap();
        let layer = layer(&[
            Entry::Dir("usr/etc/", 0o755),
            Entry::Symlink("etc", "usr/etc"),
        ]);
        apply_layer(root.path(), layer.as_slice()).unwrap();

        let err = super::prepare_mount_points(root.path()).unwrap_err();
        assert_eq!(format!("{err:#}"), "the image's /etc is not a directory");
    }

    #[test]
    fn prepares_mount_points() {
        use Entry::*;

        let root = tempfile::tempdir().unwrap();
        let layer = layer(&[
            Dir("etc/", 0o755),
            Symlink("etc/resolv.conf", "../run/systemd/resolve/stub-resolv.conf"),
            File("etc/hosts", 0o644, "127.0.0.1 localhost"),
            Symlink("tmp", "var/tmp"),
        ]);
        apply_layer(root.path(), layer.as_slice()).unwrap();
        super::prepare_mount_points(root.path()).unwrap();

        insta::assert_snapshot!(listing(root.path()), @r#"
        connector-mount/ 755
        dev/ 755
        etc/ 755
        etc/hosts 644 links=1 "127.0.0.1 localhost"
        etc/resolv.conf 644 links=1 ""
        proc/ 755
        tmp/ 755
        "#);
    }
}
