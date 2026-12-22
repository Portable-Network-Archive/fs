use crate::entry_index::{ChunkRuns, EntryLocator};
use crate::file_tree::{
    CipherConfig, DirContent, FileData, FileTree, FsContent, FsNode, ROOT_INODE, get_gid, get_perm,
    get_uid, make_dir_node,
};
use fuser::{FileAttr, FileType, INodeNo};
use pna::{
    Archive, Chunk, ChunkType, DataKind, DirEntryBuilder, EntryName, EntryReference,
    ExtendedAttribute, FileEntryBuilder, HardLinkEntryBuilder, HashAlgorithm, Metadata,
    NormalEntry, OwnerGid, OwnerGroupName, OwnerUid, OwnerUserName, PermissionMode, ReadEntry,
    ReadOptions, SolidEntry, SymlinkEntryBuilder, WriteOptions, XattrName, XattrValue,
};
use std::collections::HashMap;
use std::io::{Read, Write as IoWrite};
use std::path::Path;
use std::process;
use std::sync::atomic::AtomicU32;
use std::time::{Duration, SystemTime};
use std::{fs, io};

/// Remove any leftover `.{stem}.tmp.{pid}` files next to `archive_path`.
/// Threshold beyond which a `.archive.tmp.<pid>` file is considered
/// abandoned regardless of whether some process still holds that PID.
/// Linux recycles PIDs, so a pure `kill(pid, 0)` liveness check has a
/// long-tail false-positive: another, unrelated process can re-use the
/// PID of the writer that crashed, and the tmp file would survive
/// indefinitely. Anything older than this threshold almost certainly
/// belongs to a previous mount that has since died.
const STALE_TMP_AGE: Duration = Duration::from_secs(60 * 60); // 1h

pub(crate) fn cleanup_stale_tmp(archive_path: &Path) {
    let dir = archive_path.parent().unwrap_or(Path::new("."));
    let stem = match archive_path.file_name() {
        Some(s) => s.to_string_lossy().into_owned(),
        None => return,
    };
    let prefix = format!(".{stem}.tmp.");
    let rd = match dir.read_dir() {
        Ok(rd) => rd,
        Err(e) => {
            log::warn!("cleanup_stale_tmp: read_dir({dir:?}) failed: {e}");
            return;
        }
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        let Some(pid_str) = name_str.strip_prefix(&prefix) else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };

        let mut alive = false;
        #[cfg(unix)]
        {
            let ret = unsafe { libc::kill(pid as i32, 0) };
            if ret == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM) {
                alive = true;
            }
        }
        if alive {
            // PID could be recycled — fall through to age-based eviction
            // before declaring the file safe to keep.
            let too_old = entry
                .metadata()
                .and_then(|m| m.modified())
                .map(|m| m.elapsed().unwrap_or_default() > STALE_TMP_AGE)
                .unwrap_or(false);
            if !too_old {
                continue;
            }
            log::warn!(
                "cleanup_stale_tmp: removing {:?} (PID {pid} alive but file > {:?})",
                entry.path(),
                STALE_TMP_AGE
            );
        }
        if let Err(e) = fs::remove_file(entry.path()) {
            log::warn!("cleanup_stale_tmp: remove {:?} failed: {e}", entry.path());
        }
    }
}

/// Load a PNA archive from `archive_path`, optionally decrypting with `password`.
pub(crate) fn load(archive_path: &Path, password: Option<String>) -> io::Result<FileTree> {
    load_impl(archive_path, password, false)
}

/// Builds the same tree as [`load`], but retains the archive image and file
/// locators instead of decoded bodies. Decoding to a sink at mount still
/// validates each represented body and measures its size independently of fSIZ.
pub(crate) fn load_lazy(archive_path: &Path, password: Option<String>) -> io::Result<FileTree> {
    load_impl(archive_path, password, true)
}

fn load_impl(
    archive_path: &Path,
    password: Option<String>,
    lazy_bodies: bool,
) -> io::Result<FileTree> {
    cleanup_stale_tmp(archive_path);

    let data = fs::read(archive_path)?;

    // Derive password bytes before moving `password` into the tree.
    let password_bytes: Option<Vec<u8>> = password.as_deref().map(|s| s.as_bytes().to_vec());

    let mut tree = FileTree::new(archive_path.to_path_buf(), password);

    let root = make_dir_node(ROOT_INODE, ".".into());
    tree.insert_node(root, None)?;

    let pw = password_bytes.as_deref();

    // Pass 1 stores File / Dir / Symlink directly; HardLink entries are
    // deferred because their source path may appear later in the archive
    // (or itself be another hardlink).
    let mut pending_hardlinks: Vec<PendingHardlink> = Vec::new();

    if lazy_bodies {
        // Validate the header exactly as the eager path does, then walk
        // chunk runs directly: the run's offset is known by construction
        // because this loop is the iteration, so locators can never
        // drift out of alignment with the entries they describe.
        let mut runs = ChunkRuns::new(&data)?;
        while let Some((offset, chunks)) = runs.next_run()? {
            if chunks[0].ty() == ChunkType::FHED {
                let entry = NormalEntry::parse_chunks(chunks)?;
                let locator = EntryLocator::Normal { offset };
                if let Some(p) = add_normal_entry(&mut tree, entry, pw, Some(locator))? {
                    pending_hardlinks.push(p);
                }
            } else {
                let solid = SolidEntry::parse_chunks(chunks)?;
                let solid_opts = ReadOptions::with_password(pw);
                for (member_index, e) in solid.entries(&solid_opts)?.enumerate() {
                    let e = e?;
                    let locator = EntryLocator::SolidMember {
                        block_offset: offset,
                        member_index,
                    };
                    if let Some(p) = add_normal_entry(&mut tree, e, pw, Some(locator))? {
                        pending_hardlinks.push(p);
                    }
                }
            }
        }
        // Retain the image only when something can still decode from
        // it; a tree of directories and symlinks has no lazy bodies.
        if tree.has_lazy_entries() {
            tree.set_archive_bytes(data);
        }
    } else {
        let mut archive = Archive::read_header_from_slice(&data)?;
        for entry in archive.entries_slice() {
            let entry = entry?;
            match entry {
                ReadEntry::Normal(e) => {
                    if let Some(p) = add_normal_entry(&mut tree, e, pw, None)? {
                        pending_hardlinks.push(p);
                    }
                }
                ReadEntry::Solid(solid) => {
                    let solid_opts = ReadOptions::with_password(pw);
                    for e in solid.entries(&solid_opts)? {
                        if let Some(p) = add_normal_entry(&mut tree, e?, pw, None)? {
                            pending_hardlinks.push(p);
                        }
                    }
                }
            }
        }
    }

    // Pass 2 retries until no further progress, so chains
    // hardlink → hardlink → file resolve regardless of archive order.
    while !pending_hardlinks.is_empty() {
        let before = pending_hardlinks.len();
        let mut still_pending = Vec::with_capacity(pending_hardlinks.len());
        for pending in pending_hardlinks.drain(..) {
            if !resolve_hardlink(&mut tree, &pending)? {
                still_pending.push(pending);
            }
        }
        pending_hardlinks = still_pending;
        if pending_hardlinks.len() == before {
            for p in &pending_hardlinks {
                log::warn!(
                    "load: dropping hardlink '{}' -> '{}': source not found in archive",
                    p.link_path.display(),
                    p.source_path.display()
                );
            }
            break;
        }
    }

    tree.recompute_directory_nlinks();
    Ok(tree)
}

/// A `DataKind::HardLink` entry deferred for resolution after pass 1.
struct PendingHardlink {
    link_path: std::path::PathBuf,
    source_path: std::path::PathBuf,
    /// Used to bump the source inode's `ctime` (POSIX: link updates it).
    mtime: SystemTime,
}

fn resolve_hardlink(tree: &mut FileTree, p: &PendingHardlink) -> io::Result<bool> {
    let source_ino = match tree.resolve_path(&p.source_path) {
        Some(ino) => ino,
        None => return Ok(false),
    };
    // POSIX forbids hardlinks to directories. A malformed or hostile
    // archive whose hardlink entry points at a dir path would otherwise
    // create a directory cycle on load. Drop and warn — caller treats
    // this as a non-fatal corruption signal.
    if matches!(
        tree.get(source_ino).map(|n| &n.content),
        Some(FsContent::Directory(_))
    ) {
        log::warn!(
            "load: refusing hardlink '{}' -> '{}': source is a directory",
            p.link_path.display(),
            p.source_path.display()
        );
        eprintln!(
            "pnafs: WARNING: dropping hardlink '{}' -> '{}' (source is a directory)",
            p.link_path.display(),
            p.source_path.display()
        );
        return Ok(true);
    }
    let (parent_ino, name) = match split_parent(tree, &p.link_path)? {
        Some(v) => v,
        None => return Ok(true),
    };
    if tree.lookup_child(parent_ino, &name).is_some() {
        return Ok(true);
    }
    if let Some(parent) = tree.get_mut(parent_ino)
        && let FsContent::Directory(dir) = &mut parent.content
    {
        dir.insert(name.clone(), source_ino);
    }
    if let Some(src) = tree.get_mut(source_ino) {
        src.attr.nlink += 1;
        src.attr.ctime = p.mtime.max(src.attr.ctime);
    }
    Ok(true)
}

fn split_parent(tree: &mut FileTree, path: &Path) -> io::Result<Option<(u64, std::ffi::OsString)>> {
    let parent_ino = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => tree.make_dir_all(p, ROOT_INODE)?,
        _ => ROOT_INODE,
    };
    let name = match path.components().next_back() {
        Some(c) => c.as_os_str().to_owned(),
        None => return Ok(None),
    };
    Ok(Some((parent_ino, name)))
}

fn add_normal_entry(
    tree: &mut FileTree,
    entry: NormalEntry<impl AsRef<[u8]>>,
    password: Option<&[u8]>,
    locator: Option<EntryLocator>,
) -> io::Result<Option<PendingHardlink>> {
    let now = SystemTime::now();
    let header = entry.header();
    let metadata = entry.metadata();
    let entry_path = header.path().as_path().to_path_buf();

    if header.data_kind() == DataKind::HARD_LINK {
        let opts = ReadOptions::with_password(password);
        let mut buf = Vec::new();
        entry.reader(&opts)?.read_to_end(&mut buf)?;
        let source_str = String::from_utf8_lossy(&buf).into_owned();
        let mtime = metadata
            .modified()
            .map_or(now, |d| SystemTime::UNIX_EPOCH + d);
        return Ok(Some(PendingHardlink {
            link_path: entry_path,
            source_path: std::path::PathBuf::from(source_str),
            mtime,
        }));
    }

    let parent_ino = match entry_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => tree.make_dir_all(p, ROOT_INODE)?,
        _ => ROOT_INODE,
    };
    let name = match entry_path.components().next_back() {
        Some(c) => c.as_os_str().to_owned(),
        None => return Ok(None),
    };

    let ino = tree.next_inode();

    let mut attr = FileAttr {
        ino: INodeNo(ino),
        size: 0, // Corrected below after decoding entry data
        blocks: 1,
        atime: metadata
            .modified()
            .map_or(now, |d| SystemTime::UNIX_EPOCH + d),
        mtime: metadata
            .modified()
            .map_or(now, |d| SystemTime::UNIX_EPOCH + d),
        ctime: metadata
            .modified()
            .map_or(now, |d| SystemTime::UNIX_EPOCH + d),
        crtime: metadata
            .created()
            .map_or(now, |d| SystemTime::UNIX_EPOCH + d),
        kind: match header.data_kind() {
            DataKind::FILE => FileType::RegularFile,
            DataKind::DIRECTORY => FileType::Directory,
            DataKind::SYMBOLIC_LINK => FileType::Symlink,
            // HardLink is handled above and never reaches this match.
            DataKind::HARD_LINK => unreachable!("hardlinks are deferred to pass 2"),
            // Reserved/private data kinds belong to future PNA spec
            // extensions or application-specific archives that pnafs
            // does not know how to mount. Surfacing the error keeps
            // load() honest rather than silently mistyping the entry.
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "PNA archive entry uses an unsupported (reserved or private) data kind",
                ));
            }
        },
        perm: get_perm(metadata),
        nlink: 1,
        uid: get_uid(metadata),
        gid: get_gid(metadata),
        rdev: 0,
        blksize: 512,
        flags: 0,
    };

    let cipher = CipherConfig::from_entry_header(header);

    let opts = ReadOptions::with_password(password);

    let content = match header.data_kind() {
        DataKind::DIRECTORY => FsContent::Directory(crate::file_tree::DirContent::new()),
        DataKind::SYMBOLIC_LINK => {
            let mut buf = Vec::new();
            entry.reader(&opts)?.read_to_end(&mut buf)?;
            let target = std::ffi::OsString::from(String::from_utf8_lossy(&buf).into_owned());
            // POSIX: lstat on a symlink reports st_size == byte length of
            // the target string. The default attr.size of 0 (set above) is
            // wrong for symlinks; mirror the in-memory `create_symlink`
            // path, which sets size from the target length.
            attr.size = target.len() as u64;
            FsContent::Symlink(target)
        }
        DataKind::FILE => {
            // Always decode: fSIZ is only a hint and must not be trusted for
            // attr.size or any load-strategy decisions.  The only reliable
            // source of the true file size is the decoded data itself.
            if let Some(locator) = locator {
                // Lazy loading still decodes the body exactly once here —
                // streaming it to a sink to measure the true size — but
                // retains nothing: the node keeps only its locator, and
                // the body is decoded again on first use.
                let mut reader = entry.reader(&opts)?;
                attr.size = io::copy(&mut reader, &mut io::sink())?;
                FsContent::File(FileData::Lazy { locator, cipher })
            } else {
                let mut buf = Vec::new();
                entry.reader(&opts)?.read_to_end(&mut buf)?;
                attr.size = buf.len() as u64;
                FsContent::File(FileData::Clean { data: buf, cipher })
            }
        }
        DataKind::HARD_LINK => unreachable!("hardlinks are deferred to pass 2"),
        // Reserved/private kinds were rejected above; reaching this arm
        // would mean the first match's invariant was broken.
        _ => unreachable!("reserved/private data kinds were rejected earlier"),
    };

    let xattrs = metadata
        .xattrs()
        .iter()
        .map(|x| (x.name().to_owned(), x.value().to_vec()))
        .collect();

    let node = FsNode {
        name,
        parent: None,
        attr,
        content,
        xattrs,
        open_count: AtomicU32::new(0),
    };

    // If a node with this name already exists under parent (e.g. incremental
    // archives), update it in-place reusing the existing inode.
    let existing_ino = tree
        .lookup_child(parent_ino, &node.name)
        .map(|n| n.attr.ino.0);

    if let Some(existing) = existing_ino {
        if let Some(existing_node) = tree.get_mut(existing) {
            // When replacing an existing directory with another directory entry,
            // preserve the children map — it may already contain nodes inserted
            // by earlier file entries (e.g., "dir/file.txt" before "dir").
            let preserve_children = matches!(existing_node.content, FsContent::Directory(_))
                && matches!(node.content, FsContent::Directory(_));
            let preserved = if preserve_children {
                match std::mem::replace(
                    &mut existing_node.content,
                    FsContent::Directory(DirContent::new()),
                ) {
                    old @ FsContent::Directory(_) => Some(old),
                    _ => None,
                }
            } else {
                None
            };
            let parent = existing_node.parent;
            let preserved_open = existing_node
                .open_count
                .load(std::sync::atomic::Ordering::Relaxed);
            *existing_node = FsNode {
                name: node.name,
                parent,
                attr: FileAttr {
                    ino: INodeNo(existing),
                    ..node.attr
                },
                content: preserved.unwrap_or(node.content),
                xattrs: node.xattrs,
                open_count: AtomicU32::new(preserved_open),
            };
        }
    } else {
        tree.insert_node(node, Some(parent_ino))?;
    }

    Ok(None)
}

/// Save the in-memory `FileTree` back to disk atomically.
///
/// Writes to a temporary file `.{stem}.tmp.{pid}`, finalizes, calls `sync_all()`,
/// then renames the temporary file over the original archive path.
pub(crate) fn save(tree: &FileTree) -> io::Result<()> {
    let archive_path = tree.archive_path();

    // Password guard via collect_dfs
    let nodes = tree.collect_dfs();
    for (_, node, _) in &nodes {
        // Lazy entries have no decoded body to write. Read-only mounts
        // (the only producers of lazy entries) never save, so reaching
        // this means a caller error — fail explicitly instead of
        // writing an empty body.
        if matches!(&node.content, FsContent::File(FileData::Lazy { .. })) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot save a tree with unmaterialized lazy entries",
            ));
        }
        if let FsContent::File(
            FileData::Clean {
                cipher: Some(_), ..
            }
            | FileData::Dirty {
                cipher: Some(_), ..
            },
        ) = &node.content
            && tree.password().is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot re-encrypt: archive requires password but none was provided",
            ));
        }
    }

    cleanup_stale_tmp(archive_path);

    let dir = archive_path.parent().unwrap_or(Path::new("."));
    let stem = archive_path
        .file_name()
        .unwrap_or(archive_path.as_os_str())
        .to_string_lossy();
    let tmp_path = dir.join(format!(".{}.tmp.{}", stem, process::id()));

    let tmp_file = fs::File::create(&tmp_path)?;

    let result = (|| -> io::Result<()> {
        let mut archive = Archive::write_header(tmp_file)?;

        // Track which inodes have already been written as their primary
        // (File / Symlink) entry. Subsequent occurrences of the same inode
        // are written as HardLink entries that reference the primary path.
        let mut primary_path: HashMap<crate::file_tree::Inode, String> = HashMap::new();

        for (ino, node, archive_path_str) in &nodes {
            let entry_name = EntryName::from_lossy(archive_path_str);

            match &node.content {
                FsContent::Directory(_) => {
                    let mut builder = DirEntryBuilder::new(entry_name);
                    builder.metadata(build_primary_metadata(node)?);
                    archive.add_entry(builder.build()?)?;
                }
                FsContent::Symlink(target) => {
                    if let Some(original) = primary_path.get(ino) {
                        // A second directory entry for an inode we already
                        // wrote — write a hardlink pointing at the primary.
                        write_hardlink_entry(
                            &mut archive,
                            entry_name,
                            original,
                            node.attr.mtime,
                            node.attr.crtime,
                        )?;
                    } else {
                        primary_path.insert(*ino, archive_path_str.clone());
                        let target_path = std::path::PathBuf::from(target);
                        // Preserve an absolute target's leading `/`:
                        // `from_lossy` strips the root (libpna documents
                        // `from_lossy("/foo") == "foo"`), which silently
                        // rewrites `/etc/x` to `etc/x` and breaks readlink
                        // byte-accuracy. The lossy, root-preserving variant
                        // keeps the same infallible/lossy contract.
                        let reference = EntryReference::from_path_lossy_preserve_root(&target_path);
                        let mut builder = SymlinkEntryBuilder::new(entry_name, reference)?;
                        builder.metadata(build_primary_metadata(node)?);
                        archive.add_entry(builder.build()?)?;
                    }
                }
                FsContent::File(fc) => {
                    if let Some(original) = primary_path.get(ino) {
                        write_hardlink_entry(
                            &mut archive,
                            entry_name,
                            original,
                            node.attr.mtime,
                            node.attr.crtime,
                        )?;
                    } else {
                        primary_path.insert(*ino, archive_path_str.clone());
                        let write_opts = build_write_options(fc, tree.password())?;
                        let mut builder =
                            FileEntryBuilder::new_with_options(entry_name, write_opts)?;
                        builder.write_all(fc.data())?;
                        builder.metadata(build_primary_metadata(node)?);
                        archive.add_entry(builder.build()?)?;
                    }
                }
                FsContent::Special(sf) => {
                    // PNA's on-disk format does not yet have a DataKind for
                    // block / char / fifo / socket, so the node only lives
                    // for the lifetime of the mount. Surface the drop on
                    // both `log::warn!` (for any installed logger) and
                    // stderr (so users without a logger configured still
                    // see the data-loss warning).
                    //
                    // Forward-compatibility: when PNA gains a special-file
                    // datakind, replace this branch with a builder dispatch
                    // mirroring the Symlink arm above; the matching
                    // FsContent::Special arms in file_tree.rs / filesystem.rs
                    // (set_size, set_times, write_file, read) should be
                    // revisited at the same time.
                    log::warn!(
                        "save: dropping {:?} entry '{}' (rdev: {}); the PNA \
                         format does not yet represent special-file nodes",
                        sf.kind,
                        archive_path_str,
                        sf.rdev,
                    );
                    eprintln!(
                        "pnafs: WARNING: dropping {:?} entry '{}' (rdev: {}); \
                         PNA cannot represent special-file nodes",
                        sf.kind, archive_path_str, sf.rdev
                    );
                }
            }
        }

        // Finalize returns the inner writer so we can sync before rename.
        let inner = archive.finalize()?;
        inner.sync_all()?;
        drop(inner);

        fs::rename(&tmp_path, archive_path)?;
        // The parent-dir fsync is what makes the rename durable across a
        // crash. Failing to open or sync it leaves the rename only in
        // page-cache, which can disappear on power loss — log loudly but
        // don't abort the save (the bytes are already in the kernel's
        // queue and the mount may be on a filesystem that doesn't expose
        // a directory fd, e.g. some FUSE backends).
        if let Some(parent_dir) = archive_path.parent() {
            match fs::File::open(parent_dir) {
                Ok(dir_file) => {
                    if let Err(e) = dir_file.sync_all() {
                        log::error!("save: parent-dir sync_all failed for {parent_dir:?}: {e}");
                    }
                }
                Err(e) => log::error!("save: cannot open parent dir {parent_dir:?}: {e}"),
            }
        }
        Ok(())
    })();

    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }

    result
}

/// Write a `DataKind::HardLink` entry referencing an existing primary path.
fn write_hardlink_entry<W: IoWrite>(
    archive: &mut Archive<W>,
    entry_name: EntryName,
    primary_path: &str,
    mtime: SystemTime,
    crtime: SystemTime,
) -> io::Result<()> {
    // A hardlink's reference is an in-archive entry path, which never
    // carries a leading root, so the root-stripping vs root-preserving
    // distinction is a no-op here. Use the same root-preserving
    // constructor as the symlink path for one consistent contract.
    let reference =
        EntryReference::from_path_lossy_preserve_root(&std::path::PathBuf::from(primary_path));
    let mut builder = HardLinkEntryBuilder::new(entry_name, reference)?;
    builder.metadata(
        Metadata::new()
            .with_modified(system_time_to_pna(mtime))
            .with_created(system_time_to_pna(crtime)),
    );
    let entry = builder.build()?;
    archive.add_entry(entry)?;
    Ok(())
}

/// Build `WriteOptions` for `fc`, given the mount-level password.
///
/// The mount-password default (`CipherConfig::default_for_password`) only
/// applies to `FileData::New` — files that were created during this
/// mount and have no on-disk cipher state of their own. For pre-existing
/// entries (`Clean` / `Dirty`) the `cipher` field is authoritative: a
/// plaintext file stays plaintext even if the user passed `--password`,
/// otherwise mounting an unencrypted archive with a password and saving
/// would silently re-encrypt every entry.
fn build_write_options(fc: &FileData, password: Option<&str>) -> io::Result<WriteOptions> {
    let effective = fc.cipher().copied().or_else(|| match fc {
        FileData::New(_) => password.map(|_| CipherConfig::default_for_password()),
        FileData::Clean { .. } | FileData::Dirty { .. } | FileData::Lazy { .. } => None,
    });
    match effective {
        Some(cfg) => {
            let pwd = password.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cipher config requires a password",
                )
            })?;
            Ok(WriteOptions::builder()
                .encryption(cfg.encryption)
                .cipher_mode(cfg.cipher_mode)
                .hash_algorithm(HashAlgorithm::argon2id())
                .password(Some(pwd.as_bytes()))
                .build())
        }
        None => Ok(WriteOptions::builder().build()),
    }
}

fn system_time_to_pna(t: SystemTime) -> Option<pna::Duration> {
    t.duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|d| pna::Duration::seconds(d.as_secs() as i64))
}

/// Build the `Metadata` for `node`'s mtime / crtime / owner / permission /
/// xattrs via the `Metadata` owner-facet API (`with_owner_uid` /
/// `with_owner_gid` / `with_owner_user_name` / `with_owner_group_name` /
/// `with_permission_mode`).
/// Centralised so that all primary-entry paths (file, dir, symlink)
/// round-trip the same metadata.
///
/// pna 0.39 removed the legacy `fPRM` (`Permission`) API entirely;
/// writing the owner facets directly keeps save → load stable and is
/// the only supported path.
fn build_primary_metadata(node: &FsNode) -> io::Result<Metadata> {
    let (uid, uname, gid, gname, perm) = owner_facets(node);
    let mut xattrs = Vec::with_capacity(node.xattrs.len());
    for (name, value) in &node.xattrs {
        let xname = XattrName::try_from(name.as_str()).map_err(io::Error::other)?;
        let xvalue = XattrValue::try_from(value.as_slice()).map_err(io::Error::other)?;
        xattrs.push(ExtendedAttribute::new(xname, xvalue));
    }
    Ok(Metadata::new()
        .with_modified(system_time_to_pna(node.attr.mtime))
        .with_created(system_time_to_pna(node.attr.crtime))
        .with_owner_uid(Some(OwnerUid::from(uid)))
        .with_owner_gid(Some(OwnerGid::from(gid)))
        .with_owner_user_name(OwnerUserName::new(uname).ok())
        .with_owner_group_name(OwnerGroupName::new(gname).ok())
        .with_permission_mode(Some(PermissionMode::from(perm)))
        .with_xattrs(xattrs))
}

/// Resolve the owner facets for `node`: numeric ids and permission bits
/// come straight from the inode, while user/group names are looked up
/// from the local passwd/group databases (empty when unresolvable, so
/// synthetic test ids stay host-independent).
#[cfg(unix)]
fn owner_facets(node: &FsNode) -> (u64, String, u64, String, u16) {
    let uname = nix::unistd::User::from_uid(nix::unistd::Uid::from_raw(node.attr.uid))
        .ok()
        .flatten()
        .map(|u| u.name)
        .unwrap_or_default();
    let gname = nix::unistd::Group::from_gid(nix::unistd::Gid::from_raw(node.attr.gid))
        .ok()
        .flatten()
        .map(|g| g.name)
        .unwrap_or_default();
    (
        u64::from(node.attr.uid),
        uname,
        u64::from(node.attr.gid),
        gname,
        node.attr.perm,
    )
}

#[cfg(not(unix))]
fn owner_facets(node: &FsNode) -> (u64, String, u64, String, u16) {
    (
        node.attr.uid as u64,
        String::new(),
        node.attr.gid as u64,
        String::new(),
        node.attr.perm,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_tree::{ROOT_INODE, ROOT_OWNER};
    use pna::{Archive, DirEntryBuilder, FileEntryBuilder, Metadata, WriteOptions};
    use std::io::Write as IoWrite;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn create_plain_archive(dir: &TempDir, filename: &str, files: &[(&str, &[u8])]) -> PathBuf {
        let path = dir.path().join(filename);
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        for (name, data) in files {
            let entry_name = pna::EntryName::from_lossy(name);
            let data = *data;
            archive
                .write_file(
                    entry_name,
                    Metadata::new(),
                    WriteOptions::builder().build(),
                    |w| {
                        w.write_all(data)?;
                        Ok(())
                    },
                )
                .unwrap();
        }
        archive.finalize().unwrap();
        path
    }

    #[test]
    fn load_empty_archive() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "empty.pna", &[]);
        let tree = load(&path, None).unwrap();
        assert!(tree.get(ROOT_INODE).is_some());
        assert_eq!(tree.children(ROOT_INODE).unwrap().count(), 0);
        assert!(!tree.is_dirty());
    }

    #[test]
    fn load_single_file() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "single.pna", &[("hello.txt", b"world")]);
        let tree = load(&path, None).unwrap();
        let children: Vec<_> = tree.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].0, std::ffi::OsStr::new("hello.txt"));
        assert!(matches!(
            children[0].1.content,
            FsContent::File(FileData::Clean { .. })
        ));
        assert_eq!(children[0].1.attr.size, 5); // b"world"
    }

    #[test]
    fn load_cleans_stale_tmp() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "test.pna", &[]);
        // create a stale tmp file
        let stale = dir.path().join(".test.pna.tmp.99999");
        std::fs::write(&stale, b"stale").unwrap();
        let _tree = load(&path, None).unwrap();
        assert!(!stale.exists(), "stale tmp should be deleted");
    }

    #[test]
    fn load_nested_dirs() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "nested.pna", &[("a/b/c.txt", b"x")]);
        let tree = load(&path, None).unwrap();

        // Root should have exactly one child: "a" (a directory).
        let root_children: Vec<_> = tree.children(ROOT_INODE).unwrap().collect();
        assert_eq!(root_children.len(), 1);
        assert_eq!(root_children[0].0.to_str().unwrap(), "a");

        // "a" should have exactly one child: "b" (a directory).
        let a_ino = root_children[0].1.attr.ino.0;
        let a_children: Vec<_> = tree.children(a_ino).unwrap().collect();
        assert_eq!(a_children.len(), 1);
        assert_eq!(a_children[0].0.to_str().unwrap(), "b");

        // "b" should have exactly one child: "c.txt".
        let b_ino = a_children[0].1.attr.ino.0;
        let b_children: Vec<_> = tree.children(b_ino).unwrap().collect();
        assert_eq!(b_children.len(), 1);
        assert_eq!(b_children[0].0.to_str().unwrap(), "c.txt");
    }

    #[test]
    fn load_solid_entry_force_loaded() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("solid.pna");
        let writer = std::fs::File::create(&path).unwrap();
        let mut solid =
            Archive::write_solid_header(writer, WriteOptions::builder().build()).unwrap();
        solid
            .write_file(
                pna::EntryName::from_lossy("solid_file.txt"),
                Metadata::new(),
                |w| {
                    w.write_all(b"hello")?;
                    Ok(())
                },
            )
            .unwrap();
        solid.finalize().unwrap();

        let tree = load(&path, None).unwrap();
        let children: Vec<_> = tree.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].0, std::ffi::OsStr::new("solid_file.txt"));
        assert!(matches!(
            children[0].1.content,
            FsContent::File(FileData::Clean { .. })
        ));
    }

    #[test]
    fn load_encrypted_normal_entry_loaded() {
        use pna::{CipherMode, Encryption};

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("encrypted.pna");
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        // write_file() doesn't write fSIZ, so the entry will be force-loaded.
        archive
            .write_file(
                pna::EntryName::from_lossy("secret.txt"),
                Metadata::new(),
                WriteOptions::builder()
                    .encryption(Encryption::AES)
                    .cipher_mode(CipherMode::CTR)
                    .password(Some(b"testpass"))
                    .build(),
                |w| {
                    w.write_all(b"secret data")?;
                    Ok(())
                },
            )
            .unwrap();
        archive.finalize().unwrap();

        let tree = load(&path, Some("testpass".to_string())).unwrap();
        let children: Vec<_> = tree.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].0, std::ffi::OsStr::new("secret.txt"));
        assert!(matches!(
            children[0].1.content,
            FsContent::File(FileData::Clean { .. })
        ));
    }

    /// POSIX: a directory's `nlink` is `2 + #subdirectories` (`.` plus one
    /// `..` from each child directory). A flat `nlink: 1` for every loaded
    /// directory would make `stat()` lie to userspace.
    #[test]
    fn load_directories_have_posix_nlink() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(
            &dir,
            "nlink.pna",
            &[
                ("a/file.txt", b"x"),
                ("a/b/c/leaf.txt", b"y"),
                ("a/b/d/leaf.txt", b"z"),
            ],
        );
        let tree = load(&path, None).unwrap();

        let root_children: Vec<_> = tree.children(ROOT_INODE).unwrap().collect();
        assert_eq!(tree.get(ROOT_INODE).unwrap().attr.nlink, 3); // self + ..parent + a
        let a_ino = root_children[0].1.attr.ino.0;
        assert_eq!(tree.get(a_ino).unwrap().attr.nlink, 3); // self + b
        let b_ino = tree
            .children(a_ino)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("b"))
            .unwrap()
            .1
            .attr
            .ino
            .0;
        assert_eq!(tree.get(b_ino).unwrap().attr.nlink, 4); // self + c + d
        let c_ino = tree
            .children(b_ino)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("c"))
            .unwrap()
            .1
            .attr
            .ino
            .0;
        assert_eq!(tree.get(c_ino).unwrap().attr.nlink, 2); // self only
    }

    /// xattrs should round-trip through load → save → load. libpna 0.33 has
    /// a per-entry `xattrs` API; before this fix both directions silently
    /// dropped them.
    #[test]
    fn xattrs_round_trip_through_save_and_load() {
        use pna::ExtendedAttribute;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("xattrs.pna");
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        let mut builder = pna::FileEntryBuilder::new_with_options(
            pna::EntryName::from_lossy("doc.txt"),
            WriteOptions::builder().build(),
        )
        .unwrap();
        builder.metadata(Metadata::new().with_xattrs(vec![
            ExtendedAttribute::new(
                XattrName::try_from("user.tag").unwrap(),
                XattrValue::try_from(b"red".as_slice()).unwrap(),
            ),
            ExtendedAttribute::new(
                XattrName::try_from("user.note").unwrap(),
                XattrValue::try_from(b"hello".as_slice()).unwrap(),
            ),
        ]));
        let entry = builder.build().unwrap();
        archive.add_entry(entry).unwrap();
        archive.finalize().unwrap();

        // Load: xattrs should populate FsNode.xattrs.
        let tree = load(&path, None).unwrap();
        let (_, node) = tree
            .children(ROOT_INODE)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("doc.txt"))
            .unwrap();
        let ino = node.attr.ino.0;
        let xattrs = &tree.get(ino).unwrap().xattrs;
        assert_eq!(xattrs.len(), 2);
        assert_eq!(xattrs.get("user.tag").unwrap(), b"red");
        assert_eq!(xattrs.get("user.note").unwrap(), b"hello");

        // Mark dirty and save round-trip.
        let mut tree = tree;
        // Touch the file to flip Clean -> Dirty so save will rewrite it.
        tree.write_file(ino, 0, b"x").unwrap();
        save(&tree).unwrap();
        let reloaded = load(&path, None).unwrap();
        let (_, node) = reloaded
            .children(ROOT_INODE)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("doc.txt"))
            .unwrap();
        let xa = &reloaded.get(node.attr.ino.0).unwrap().xattrs;
        assert_eq!(xa.len(), 2);
        assert_eq!(xa.get("user.tag").unwrap(), b"red");
    }

    /// Mounting a plaintext archive with `--password` and saving it must
    /// not silently encrypt pre-existing plaintext entries. Only newly
    /// created (`FileData::New`) files should pick up the password's
    /// default cipher.
    #[test]
    fn save_does_not_re_encrypt_existing_plaintext_with_mount_password() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "plain.pna", &[("doc.txt", b"plaintext-bytes")]);

        // Mount with a password, but the archive itself is plaintext.
        let mut tree = load(&path, Some("ignored-pw".to_string())).unwrap();
        let (_, node) = tree
            .children(ROOT_INODE)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("doc.txt"))
            .unwrap();
        let ino = node.attr.ino.0;
        // Touch the file to flip Clean -> Dirty so save will rewrite it.
        tree.write_file(ino, 0, b"x").unwrap();
        save(&tree).unwrap();

        // Reload **without** the password — if save re-encrypted, this
        // would now require one and decoding `b"plaintext-bytes"` would
        // fail.
        let plain = load(&path, None).unwrap();
        let (_, node) = plain
            .children(ROOT_INODE)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("doc.txt"))
            .unwrap();
        assert_eq!(plain.get(node.attr.ino.0).unwrap().attr.size, 15);
    }

    /// Save must be a deterministic function of the tree: two saves of
    /// the same plaintext tree must produce byte-identical archives.
    /// `FsNode.xattrs` is therefore an ordered map (`BTreeMap`) rather
    /// than `HashMap` — `HashMap`'s `RandomState`-hashed iteration
    /// order is run-to-run unspecified, so two separately-built
    /// `FsNode` instances would emit chunks in different orders and
    /// produce byte-different archives even though their observable
    /// state matched. This case pins the contract using two xattrs
    /// whose insertion order is the opposite of their lexicographic
    /// order — the only configuration where a non-ordered backing
    /// map would visibly drift. The broader property
    /// `plain_save_is_byte_identical_when_replayed` (in
    /// `src/roundtrip_proptest.rs`) covers the same invariant over
    /// randomly-shaped trees.
    #[test]
    fn save_is_byte_deterministic_across_a_no_op_reload() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "stable.pna", &[("doc.txt", b"hello")]);

        let mut tree = load(&path, None).unwrap();
        let (_, node) = tree
            .children(ROOT_INODE)
            .unwrap()
            .find(|(n, _)| n.to_str() == Some("doc.txt"))
            .unwrap();
        let ino = node.attr.ino.0;
        // Insert xattrs whose insertion order is the reverse of their
        // sort order — the difference would surface as different byte
        // output if iteration ever became insertion-order-dependent.
        tree.setxattr(ino, "user.zz", b"late", 0).unwrap();
        tree.setxattr(ino, "user.aa", b"early", 0).unwrap();
        save(&tree).unwrap();
        let bytes_first = std::fs::read(&path).unwrap();

        let tree2 = load(&path, None).unwrap();
        save(&tree2).unwrap();
        let bytes_second = std::fs::read(&path).unwrap();

        assert_eq!(
            bytes_first, bytes_second,
            "no-op reload-and-save produced byte-different archives"
        );
    }

    // -----------------------------------------------------------------------
    // save() tests
    // -----------------------------------------------------------------------

    /// Helper: read all data for a node by inode.
    fn read_node_data(tree: &FileTree, ino: u64) -> Vec<u8> {
        tree.read_file(ino, 0, u32::MAX, |result| result.unwrap().to_vec())
    }

    /// Helper: read all data for the first child of `parent_ino` in a tree.
    fn read_first_child_data(tree: &FileTree, parent_ino: u64) -> Vec<u8> {
        let child_ino = tree
            .children(parent_ino)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        read_node_data(tree, child_ino)
    }

    /// Test 1: Clean entries are re-written with the same content.
    #[test]
    fn save_loaded_entries_rewritten() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "t1.pna", &[("hello.txt", b"world")]);
        let tree = load(&path, None).unwrap();
        save(&tree).unwrap();

        let tree2 = load(&path, None).unwrap();
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"world");
    }

    /// Test 2: Dirty data - new content appears in the archive.
    #[test]
    fn save_loaded_modified_data() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "t2.pna", &[("file.txt", b"original")]);
        let mut tree = load(&path, None).unwrap();
        let child_ino = tree
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        // Write new content (this transitions Clean -> Dirty via write_file).
        tree.write_file(child_ino, 0, b"modified").unwrap();
        save(&tree).unwrap();

        let tree2 = load(&path, None).unwrap();
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"modified");
    }

    /// Test 3: Dirty entries persist the modified data.
    #[test]
    fn save_modified_entries_persisted() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "t3.pna", &[("a.txt", b"aaa")]);
        let mut tree = load(&path, None).unwrap();
        let child_ino = tree
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        tree.write_file(child_ino, 0, b"bbb").unwrap();
        save(&tree).unwrap();

        let tree2 = load(&path, None).unwrap();
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"bbb");
    }

    /// Test 4: Created entries appear in the archive.
    #[test]
    fn save_created_entries_appear() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "t4.pna", &[]);
        let mut tree = load(&path, None).unwrap();
        tree.create_file(
            ROOT_INODE,
            std::ffi::OsStr::new("new.txt"),
            0o644,
            ROOT_OWNER,
        )
        .unwrap();
        let child_ino = tree
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        tree.write_file(child_ino, 0, b"new content").unwrap();
        save(&tree).unwrap();

        let tree2 = load(&path, None).unwrap();
        let children: Vec<_> = tree2.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].0, std::ffi::OsStr::new("new.txt"));
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"new content");
    }

    /// Test 5: Created entries are encrypted when a password is set.
    #[test]
    fn save_created_entries_encrypted() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "t5.pna", &[]);
        let mut tree = load(&path, Some("secretpwd".to_string())).unwrap();
        tree.create_file(
            ROOT_INODE,
            std::ffi::OsStr::new("enc.txt"),
            0o644,
            ROOT_OWNER,
        )
        .unwrap();
        let child_ino = tree
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        tree.write_file(child_ino, 0, b"secret").unwrap();
        save(&tree).unwrap();

        // Must be loadable with password.
        let tree2 = load(&path, Some("secretpwd".to_string())).unwrap();
        let children: Vec<_> = tree2.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"secret");

        // The reloaded entry should be Clean and carry a cipher config.
        let child_ino2 = tree2
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        let node = tree2.get(child_ino2).unwrap();
        if let FsContent::File(FileData::Clean {
            cipher: Some(c), ..
        }) = &node.content
        {
            assert!(c.encryption != pna::Encryption::NO);
        } else {
            panic!("expected Clean with cipher");
        }

        // Verify that loading without password doesn't yield plaintext
        let tree_nopass = load(&path, None);
        // Either load fails entirely, or the data is not readable as plaintext
        if let Ok(s) = tree_nopass {
            let children: Vec<_> = s.children(ROOT_INODE).unwrap().collect();
            if !children.is_empty() {
                let data = read_first_child_data(&s, ROOT_INODE);
                assert_ne!(data, b"secret", "data should be encrypted, not plaintext");
            }
        }
    }

    /// Test 6: File with cipher config but no password returns Err(InvalidInput).
    #[test]
    fn save_cipher_no_password_errors() {
        use pna::{CipherMode, Encryption};

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("enc.pna");
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        archive
            .write_file(
                pna::EntryName::from_lossy("s.txt"),
                Metadata::new(),
                WriteOptions::builder()
                    .encryption(Encryption::AES)
                    .cipher_mode(CipherMode::CTR)
                    .password(Some(b"pwd"))
                    .build(),
                |w| {
                    w.write_all(b"data")?;
                    Ok(())
                },
            )
            .unwrap();
        archive.finalize().unwrap();

        // Load with password (stores cipher config), then try to save without password.
        let mut tree = load(&path, Some("pwd".to_string())).unwrap();
        // The node is already Clean with cipher (all entries decoded at load).
        // Write to transition to Dirty (which preserves cipher).
        let child_ino = tree
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        tree.write_file(child_ino, 0, b"data").unwrap();
        // Now clear the password — the node is now Dirty with cipher config.
        tree.clear_password();

        let result = save(&tree);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    }

    /// Test 7: Round-trip load -> save -> load gives same tree and content.
    #[test]
    fn save_roundtrip_same_content() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(
            &dir,
            "rt.pna",
            &[("a/b/c.txt", b"nested"), ("top.txt", b"top")],
        );
        let tree1 = load(&path, None).unwrap();
        save(&tree1).unwrap();

        let tree2 = load(&path, None).unwrap();

        // Check top.txt
        let top = tree2.lookup_child(ROOT_INODE, std::ffi::OsStr::new("top.txt"));
        assert!(top.is_some(), "top.txt not found");
        let top_ino = top.unwrap().attr.ino.0;
        let buf = read_node_data(&tree2, top_ino);
        assert_eq!(buf, b"top");

        // Check a/b/c.txt
        let a = tree2
            .lookup_child(ROOT_INODE, std::ffi::OsStr::new("a"))
            .unwrap();
        let a_ino = a.attr.ino.0;
        let b = tree2.children(a_ino).unwrap().next().unwrap();
        let b_ino = b.1.attr.ino.0;
        let c = tree2.children(b_ino).unwrap().next().unwrap();
        let c_ino = c.1.attr.ino.0;
        let buf2 = read_node_data(&tree2, c_ino);
        assert_eq!(buf2, b"nested");
    }

    /// Test 8: Round-trip load -> write -> save -> load preserves written data.
    #[test]
    fn save_roundtrip_write_preserved() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "rt2.pna", &[("file.txt", b"old")]);
        let mut tree = load(&path, None).unwrap();
        let child_ino = tree
            .children(ROOT_INODE)
            .unwrap()
            .next()
            .unwrap()
            .1
            .attr
            .ino
            .0;
        tree.write_file(child_ino, 0, b"new").unwrap();
        save(&tree).unwrap();

        let tree2 = load(&path, None).unwrap();
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"new");
    }

    /// Test 9: Encrypted round-trip -- load with password, save, reload, data matches.
    #[test]
    fn save_encrypted_roundtrip() {
        use pna::{CipherMode, Encryption};

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("enc_rt.pna");
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        archive
            .write_file(
                pna::EntryName::from_lossy("data.txt"),
                Metadata::new(),
                WriteOptions::builder()
                    .encryption(Encryption::AES)
                    .cipher_mode(CipherMode::CTR)
                    .password(Some(b"mypwd"))
                    .build(),
                |w| {
                    w.write_all(b"encrypted content")?;
                    Ok(())
                },
            )
            .unwrap();
        archive.finalize().unwrap();

        // Load + save with password.
        let tree = load(&path, Some("mypwd".to_string())).unwrap();
        save(&tree).unwrap();

        // Reload and verify.
        let tree2 = load(&path, Some("mypwd".to_string())).unwrap();
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"encrypted content");
    }

    /// Test 10: Stale tmp file before save is cleaned up, and new tmp is renamed.
    #[test]
    fn save_stale_tmp_cleaned() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "stale.pna", &[("f.txt", b"data")]);

        // Plant a stale tmp file.
        let stale = dir.path().join(".stale.pna.tmp.99999");
        std::fs::write(&stale, b"leftover").unwrap();

        let tree = load(&path, None).unwrap();
        save(&tree).unwrap();

        // Stale file should be gone.
        assert!(!stale.exists(), "stale tmp should be cleaned up");
        // Archive should still be valid.
        let tree2 = load(&path, None).unwrap();
        let data = read_first_child_data(&tree2, ROOT_INODE);
        assert_eq!(data, b"data");
    }

    /// fSIZ is only a hint and must not be trusted, so even entries created
    /// via FileEntryBuilder (which writes fSIZ) are fully decoded on load.
    #[test]
    fn load_entry_with_fsiz_is_still_loaded() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fsiz.pna");
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();

        // Use FileEntryBuilder which writes fSIZ chunk
        let mut builder = FileEntryBuilder::new_with_options(
            pna::EntryName::from_lossy("sized.txt"),
            WriteOptions::builder().build(),
        )
        .unwrap();
        builder.write_all(b"has known size").unwrap();
        archive.add_entry(builder.build().unwrap()).unwrap();
        archive.finalize().unwrap();

        let tree = load(&path, None).unwrap();
        let children: Vec<_> = tree.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        // fSIZ is not trusted -- entry is always fully decoded
        assert!(matches!(
            children[0].1.content,
            FsContent::File(FileData::Clean { .. })
        ));
        // And attr.size should be correct
        assert_eq!(children[0].1.attr.size, 14); // "has known size" = 14 bytes
    }

    /// Test: directory mtime survives save->load round-trip.
    #[test]
    fn save_roundtrip_preserves_directory_mtime() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "dirs.pna", &[]);
        let mut tree = load(&path, None).unwrap();
        // Create a directory and set a specific mtime
        tree.make_dir(
            ROOT_INODE,
            std::ffi::OsStr::new("mydir"),
            0o755,
            0,
            ROOT_OWNER,
        )
        .unwrap();
        let dir_ino = tree
            .lookup_child(ROOT_INODE, std::ffi::OsStr::new("mydir"))
            .unwrap()
            .attr
            .ino
            .0;
        let t = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1700000000);
        tree.set_times(dir_ino, None, Some(fuser::TimeOrNow::SpecificTime(t)))
            .unwrap();
        save(&tree).unwrap();
        let tree2 = load(&path, None).unwrap();
        let dir_node = tree2
            .lookup_child(ROOT_INODE, std::ffi::OsStr::new("mydir"))
            .unwrap();
        // Verify mtime survived (truncated to seconds)
        let mtime_secs = dir_node
            .attr
            .mtime
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(mtime_secs, 1700000000);
    }

    /// Test: unlinking a file and saving removes it from the archive.
    #[test]
    fn save_after_unlink_removes_entry() {
        let dir = TempDir::new().unwrap();
        let path =
            create_plain_archive(&dir, "unlink.pna", &[("a.txt", b"aaa"), ("b.txt", b"bbb")]);
        let mut tree = load(&path, None).unwrap();
        tree.unlink(ROOT_INODE, std::ffi::OsStr::new("a.txt"))
            .unwrap();
        save(&tree).unwrap();
        let tree2 = load(&path, None).unwrap();
        let children: Vec<_> = tree2.children(ROOT_INODE).unwrap().collect();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].0, std::ffi::OsStr::new("b.txt"));
    }

    /// Regression test: when a PNA archive has file entries before their parent
    /// directory entry (e.g., "dir/file.txt" then "dir"), the directory
    /// replacement must preserve the children already inserted.
    #[test]
    fn load_dir_entry_after_child_preserves_children() {
        use std::io::Write as IoWrite;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("ordered.pna");
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        // Write file BEFORE its parent directory entry
        archive
            .write_file(
                pna::EntryName::from_lossy("mydir/child.txt"),
                Metadata::new(),
                WriteOptions::builder().build(),
                |w| {
                    w.write_all(b"hello")?;
                    Ok(())
                },
            )
            .unwrap();
        // Now write explicit directory entry for "mydir"
        let dir_entry = DirEntryBuilder::new(pna::EntryName::from_lossy("mydir"))
            .build()
            .unwrap();
        archive.add_entry(dir_entry).unwrap();
        archive.finalize().unwrap();

        let tree = load(&path, None).unwrap();
        // "mydir" should exist as a directory under root
        let mydir = tree
            .lookup_child(ROOT_INODE, std::ffi::OsStr::new("mydir"))
            .expect("mydir not found");
        let mydir_ino = mydir.attr.ino.0;
        // "child.txt" should still be a child of "mydir" (not orphaned)
        let child = tree
            .lookup_child(mydir_ino, std::ffi::OsStr::new("child.txt"))
            .expect("child.txt was orphaned by directory replacement");
        let data = match &child.content {
            FsContent::File(fd) => fd.data(),
            _ => panic!("expected file"),
        };
        assert_eq!(data, b"hello");
    }

    #[test]
    fn save_then_load_roundtrips_hardlink() {
        let dir = TempDir::new().unwrap();
        let archive_path = dir.path().join("hl.pna");
        // Build a tree with a file and a hardlink to it.
        let mut tree = crate::file_tree::FileTree::new_for_test(archive_path.clone(), None);
        let original = tree
            .create_file(
                ROOT_INODE,
                std::ffi::OsStr::new("orig.txt"),
                0o644,
                ROOT_OWNER,
            )
            .unwrap();
        let original_ino = original.attr.ino.0;
        tree.write_file(original_ino, 0, b"shared bytes").unwrap();
        tree.create_hardlink(ROOT_INODE, std::ffi::OsStr::new("alias.txt"), original_ino)
            .unwrap();

        save(&tree).unwrap();

        let reloaded = load(&archive_path, None).unwrap();
        let a = reloaded
            .lookup_child(ROOT_INODE, std::ffi::OsStr::new("orig.txt"))
            .unwrap();
        let b = reloaded
            .lookup_child(ROOT_INODE, std::ffi::OsStr::new("alias.txt"))
            .unwrap();
        assert_eq!(a.attr.ino.0, b.attr.ino.0, "hardlink should share inode");
        assert_eq!(a.attr.nlink, 2);
        // Both names see the same bytes.
        let bytes = match &a.content {
            FsContent::File(fd) => fd.data(),
            _ => panic!("expected regular file content"),
        };
        assert_eq!(bytes, b"shared bytes");
    }

    /// Symlink targets must round-trip through save → load byte-for-byte
    /// and the link node must stay reachable by name, for four edge
    /// shapes: absolute path, parent-escape (`../../`), a self-referential
    /// loop (link points at its own name), and a dangling target (no such
    /// entry in the archive). Deterministic, no random seeds.
    ///
    /// Regression guard for two fixed bugs:
    /// - #465: `archive_io::save` used `EntryReference::from_lossy`, which
    ///   strips the root, so an absolute target like `/etc/hostname`
    ///   reloaded as `etc/hostname`. Fixed by serialising symlink (and
    ///   hardlink) references with `from_path_lossy_preserve_root`.
    /// - #466: the load `DataKind::SymbolicLink` arm never set
    ///   `attr.size`, so reloaded symlinks reported `st_size == 0`
    ///   instead of the target byte length. Fixed by setting
    ///   `attr.size = target.len()` in that arm.
    ///
    /// If either regresses, the absolute-target or `attr.size` assertion
    /// below fails.
    #[test]
    fn symlink_edge_targets_round_trip_through_save_and_load() {
        // Each target must survive save→load verbatim, including the
        // leading `/` of the absolute one (#465).
        let cases: &[(&str, &str)] = &[
            ("abs", "/etc/hostname"),
            ("escape", "../../outside/secret"),
            ("selfloop", "selfloop"),
            ("dangling", "no/such/path/here"),
        ];

        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "symlinks.pna", &[]);

        // Build a tree with one symlink per edge shape, then persist it.
        let mut tree = load(&path, None).unwrap();
        for (name, target) in cases {
            let node = tree
                .create_symlink(
                    ROOT_INODE,
                    std::ffi::OsStr::new(name),
                    std::path::Path::new(target),
                    ROOT_OWNER,
                )
                .unwrap();
            match &node.content {
                FsContent::Symlink(t) => {
                    assert_eq!(
                        t,
                        std::ffi::OsStr::new(target),
                        "{name:?} verbatim in-memory"
                    );
                }
                _ => panic!("{name:?} should be a symlink in memory"),
            }
        }
        assert!(tree.is_dirty());
        save(&tree).unwrap();

        // Reload and assert readlink byte-accuracy + lookup for every
        // shape, including the dangling one (load must not resolve or
        // reject an unresolvable target).
        let reloaded = load(&path, None).unwrap();
        for (name, target) in cases {
            let node = reloaded
                .lookup_child(ROOT_INODE, std::ffi::OsStr::new(name))
                .unwrap_or_else(|| panic!("symlink {name:?} missing after round-trip"));
            assert_eq!(
                node.attr.kind,
                FileType::Symlink,
                "{name:?} should reload as a symlink"
            );
            match &node.content {
                FsContent::Symlink(t) => assert_eq!(
                    t,
                    std::ffi::OsStr::new(target),
                    "{name:?} target must round-trip verbatim (#465)"
                ),
                _ => panic!(
                    "{name:?} expected symlink content, got kind {:?}",
                    node.attr.kind
                ),
            }
            // #466: lstat on a symlink reports st_size == target length.
            assert_eq!(
                node.attr.size,
                target.len() as u64,
                "{name:?} reloaded symlink attr.size must equal target length (#466)"
            );
        }

        // A second save → load is idempotent: targets do not drift.
        save(&reloaded).unwrap();
        let twice = load(&path, None).unwrap();
        for (name, target) in cases {
            let node = twice
                .lookup_child(ROOT_INODE, std::ffi::OsStr::new(name))
                .unwrap();
            match &node.content {
                FsContent::Symlink(t) => {
                    assert_eq!(
                        t,
                        std::ffi::OsStr::new(target),
                        "{name:?} drifted on second reload"
                    );
                }
                _ => panic!("{name:?} expected symlink, got kind {:?}", node.attr.kind),
            }
            assert_eq!(
                node.attr.size,
                target.len() as u64,
                "{name:?} attr.size drifted on second reload (#466)"
            );
        }
    }

    // -----------------------------------------------------------------------
    // load_lazy tests
    // -----------------------------------------------------------------------

    use pna::{Compression, Encryption, SolidEntryBuilder};

    fn zstd_file(name: &str, data: &[u8]) -> NormalEntry {
        let mut b = FileEntryBuilder::new_with_options(
            name.into(),
            WriteOptions::builder()
                .compression(Compression::ZSTANDARD)
                .build(),
        )
        .unwrap();
        b.write_all(data).unwrap();
        b.build().unwrap()
    }

    fn store_file(name: &str, data: &[u8]) -> NormalEntry {
        let mut b = FileEntryBuilder::new_with_options(name.into(), WriteOptions::store()).unwrap();
        b.write_all(data).unwrap();
        b.build().unwrap()
    }

    /// Writes an archive from prebuilt entries (unlike
    /// `create_plain_archive`, this allows solid and encrypted entries).
    fn create_entries_archive(
        dir: &TempDir,
        filename: &str,
        entries: Vec<NormalEntry>,
        solid_members: Option<Vec<NormalEntry>>,
    ) -> PathBuf {
        let path = dir.path().join(filename);
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        if let Some(members) = solid_members {
            let mut solid = SolidEntryBuilder::new(
                WriteOptions::builder()
                    .compression(Compression::ZSTANDARD)
                    .build(),
            )
            .unwrap();
            for m in members {
                solid.add_entry(m).unwrap();
            }
            archive.add_entry(solid.build().unwrap()).unwrap();
        }
        for e in entries {
            archive.add_entry(e).unwrap();
        }
        archive.finalize().unwrap();
        path
    }

    fn child_node<'t>(tree: &'t FileTree, name: &str) -> &'t FsNode {
        tree.lookup_child(ROOT_INODE, std::ffi::OsStr::new(name))
            .unwrap_or_else(|| panic!("{name} not in tree"))
    }

    #[test]
    fn read_only_files_keep_the_mounted_archive_snapshot() {
        let dir = TempDir::new().unwrap();
        let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        let path = create_entries_archive(
            &dir,
            "lazy.pna",
            vec![store_file("small.txt", b"tiny"), zstd_file("big.bin", &big)],
            None,
        );
        let tree = load_lazy(&path, None).unwrap();

        // Both files are lazy, with exact sizes already known.
        let small = child_node(&tree, "small.txt");
        assert!(matches!(
            small.content,
            FsContent::File(FileData::Lazy { .. })
        ));
        assert_eq!(small.attr.size, 4);
        let big_ino = child_node(&tree, "big.bin").attr.ino.0;
        assert!(tree.is_lazy(big_ino));
        assert_eq!(child_node(&tree, "big.bin").attr.size, big.len() as u64);

        // Read from the immutable snapshot, even if the source is replaced.
        std::fs::write(&path, b"not the mounted archive").unwrap();

        assert_eq!(read_node_data(&tree, big_ino), big);
        assert!(tree.is_lazy(child_node(&tree, "small.txt").attr.ino.0));
    }

    #[test]
    fn load_lazy_tree_matches_eager_tree() {
        let dir = TempDir::new().unwrap();
        let path = create_entries_archive(
            &dir,
            "both.pna",
            vec![
                store_file("a.txt", b"aaa"),
                zstd_file("b.bin", &[7u8; 50_000]),
            ],
            Some(vec![
                store_file("s1.txt", b"s1"),
                store_file("s2.txt", b"s2s2"),
            ]),
        );
        let eager = load(&path, None).unwrap();
        let lazy = load_lazy(&path, None).unwrap();
        for name in ["a.txt", "b.bin", "s1.txt", "s2.txt"] {
            let e = child_node(&eager, name);
            let l = child_node(&lazy, name);
            assert_eq!(e.attr.size, l.attr.size, "{name} size");
            assert_eq!(e.attr.kind, l.attr.kind, "{name} kind");
            let ino = l.attr.ino.0;
            assert_eq!(
                read_node_data(&lazy, ino),
                read_node_data(&eager, e.attr.ino.0),
                "{name} body"
            );
        }
    }

    #[test]
    fn reading_a_solid_member_keeps_siblings_lazy() {
        let dir = TempDir::new().unwrap();
        let path = create_entries_archive(
            &dir,
            "solid.pna",
            vec![],
            Some(vec![
                store_file("m1.txt", b"one"),
                store_file("m2.txt", b"two"),
            ]),
        );
        let tree = load_lazy(&path, None).unwrap();
        let ino1 = child_node(&tree, "m1.txt").attr.ino.0;
        let ino2 = child_node(&tree, "m2.txt").attr.ino.0;
        assert!(tree.is_lazy(ino1) && tree.is_lazy(ino2));

        assert_eq!(read_node_data(&tree, ino1), b"one");
        assert!(tree.is_lazy(ino1) && tree.is_lazy(ino2));
        assert_eq!(read_node_data(&tree, ino2), b"two");
    }

    #[test]
    fn load_lazy_encrypted_roundtrip_and_wrong_password() {
        let dir = TempDir::new().unwrap();
        let enc = WriteOptions::builder()
            .compression(Compression::ZSTANDARD)
            .encryption(Encryption::AES)
            .password(Some("secret"))
            .try_build()
            .unwrap();
        let mut b = FileEntryBuilder::new_with_options("vault.bin".into(), enc).unwrap();
        b.write_all(b"classified").unwrap();
        let path = create_entries_archive(&dir, "enc.pna", vec![b.build().unwrap()], None);

        let tree = load_lazy(&path, Some("secret".to_string())).unwrap();
        let ino = child_node(&tree, "vault.bin").attr.ino.0;
        assert!(tree.is_lazy(ino));
        assert_eq!(read_node_data(&tree, ino), b"classified");

        // Size measurement decodes at load, so a missing password fails
        // the load exactly as the eager path does.
        assert!(load_lazy(&path, None).is_err());
        assert!(load(&path, None).is_err());
    }

    #[test]
    fn load_lazy_write_after_materialize_preserves_untouched_bytes() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "w.pna", &[("f.txt", b"hello world")]);
        let mut tree = load_lazy(&path, None).unwrap();
        let ino = child_node(&tree, "f.txt").attr.ino.0;
        tree.write_file(ino, 6, b"WORLD").unwrap();
        assert_eq!(read_node_data(&tree, ino), b"hello WORLD");
        // Resizing a lazy file materializes before truncating.
        let path2 = create_plain_archive(&dir, "w2.pna", &[("g.txt", b"abcdef")]);
        let mut tree2 = load_lazy(&path2, None).unwrap();
        let ino2 = child_node(&tree2, "g.txt").attr.ino.0;
        tree2.set_size(ino2, 3).unwrap();
        assert_eq!(read_node_data(&tree2, ino2), b"abc");
    }

    /// One archive component for `create_parts_archive`, in write order.
    enum ArchivePart {
        Entry(NormalEntry),
        Solid(WriteOptions, Vec<NormalEntry>),
        Hardlink(&'static str, &'static str),
    }

    fn create_parts_archive(dir: &TempDir, filename: &str, parts: Vec<ArchivePart>) -> PathBuf {
        let path = dir.path().join(filename);
        let mut archive = Archive::write_header(std::fs::File::create(&path).unwrap()).unwrap();
        for part in parts {
            match part {
                ArchivePart::Entry(e) => archive.add_entry(e).unwrap(),
                ArchivePart::Solid(opts, members) => {
                    let mut solid = SolidEntryBuilder::new(opts).unwrap();
                    for m in members {
                        solid.add_entry(m).unwrap();
                    }
                    archive.add_entry(solid.build().unwrap()).unwrap()
                }
                ArchivePart::Hardlink(name, target) => {
                    let builder = HardLinkEntryBuilder::new(
                        pna::EntryName::from_lossy(name),
                        EntryReference::from_lossy(target),
                    )
                    .unwrap();
                    archive.add_entry(builder.build().unwrap()).unwrap()
                }
            };
        }
        archive.finalize().unwrap();
        path
    }

    #[test]
    fn load_lazy_hardlink_to_solid_member_resolves_like_eager() {
        // The source lives inside a solid block; the hardlink entry may
        // precede or follow the block in the archive. Both orders must
        // resolve to the source's inode, exactly as the eager load does.
        let dir = TempDir::new().unwrap();
        for (file, hardlink_first) in [("hl-first.pna", true), ("hl-last.pna", false)] {
            let solid = ArchivePart::Solid(
                WriteOptions::builder()
                    .compression(Compression::ZSTANDARD)
                    .build(),
                vec![store_file("dir/real.bin", b"shared-body")],
            );
            let link = ArchivePart::Hardlink("link.txt", "dir/real.bin");
            let tail = ArchivePart::Entry(store_file("after.txt", b"tail"));
            let path = if hardlink_first {
                create_parts_archive(&dir, file, vec![link, solid, tail])
            } else {
                create_parts_archive(&dir, file, vec![solid, link, tail])
            };
            for lazy in [false, true] {
                let tree = if lazy {
                    load_lazy(&path, None).unwrap()
                } else {
                    load(&path, None).unwrap()
                };
                let dir_ino = child_node(&tree, "dir").attr.ino.0;
                let src = tree
                    .lookup_child(dir_ino, std::ffi::OsStr::new("real.bin"))
                    .unwrap();
                let lnk = child_node(&tree, "link.txt");
                assert_eq!(
                    src.attr.ino.0, lnk.attr.ino.0,
                    "{file} lazy={lazy}: hardlink must share the source inode"
                );
                assert_eq!(src.attr.nlink, 2, "{file} lazy={lazy}");
                let ino = src.attr.ino.0;
                assert_eq!(read_node_data(&tree, ino), b"shared-body");
                let tail_ino = child_node(&tree, "after.txt").attr.ino.0;
                assert_eq!(read_node_data(&tree, tail_ino), b"tail");
            }
        }
    }

    #[test]
    fn load_lazy_duplicate_names_in_one_solid_block_last_wins() {
        // Incremental archives legitimately repeat a path; inside one
        // solid block the later member replaces the earlier one in the
        // same inode at load. Materializing must therefore yield the
        // LAST member's body — a first-wins fill would resurrect the
        // replaced body while attr.size already describes the later
        // one (a size/body mismatch).
        let dir = TempDir::new().unwrap();
        let path = create_parts_archive(
            &dir,
            "dup-solid.pna",
            vec![ArchivePart::Solid(
                WriteOptions::builder()
                    .compression(Compression::ZSTANDARD)
                    .build(),
                vec![
                    store_file("dup.txt", b"first"),
                    store_file("other.txt", b"sibling"),
                    store_file("dup.txt", b"second-body"),
                ],
            )],
        );
        for lazy in [false, true] {
            let tree = if lazy {
                load_lazy(&path, None).unwrap()
            } else {
                load(&path, None).unwrap()
            };
            let ino = child_node(&tree, "dup.txt").attr.ino.0;
            assert_eq!(
                child_node(&tree, "dup.txt").attr.size,
                11,
                "lazy={lazy}: size must come from the later member"
            );
            assert_eq!(
                read_node_data(&tree, ino),
                b"second-body",
                "lazy={lazy}: body must be the later member's"
            );
            let other = child_node(&tree, "other.txt").attr.ino.0;
            assert_eq!(read_node_data(&tree, other), b"sibling");
        }
    }

    #[test]
    fn solid_read_skips_unnamed_file_bodies() {
        let dir = TempDir::new().unwrap();
        let opts = WriteOptions::builder()
            .encryption(Encryption::AES)
            .password(Some("other"))
            .try_build()
            .unwrap();
        let mut unnamed = FileEntryBuilder::new_with_options("".into(), opts).unwrap();
        unnamed.write_all(b"skipped").unwrap();
        let path = create_entries_archive(
            &dir,
            "unnamed.pna",
            vec![],
            Some(vec![
                store_file("before", b"first"),
                unnamed.build().unwrap(),
                store_file("after", b"last"),
            ]),
        );
        for tree in [load(&path, None).unwrap(), load_lazy(&path, None).unwrap()] {
            for (name, expected) in [("after", b"last".as_slice()), ("before", b"first")] {
                assert_eq!(
                    read_node_data(&tree, child_node(&tree, name).attr.ino.0),
                    expected
                );
            }
        }
    }

    #[test]
    fn lazy_read_keeps_its_range_while_another_file_is_read() {
        let dir = TempDir::new().unwrap();
        let path =
            create_plain_archive(&dir, "interleaved.pna", &[("a", b"alpha"), ("b", b"bravo")]);
        let tree = load_lazy(&path, None).unwrap();
        let a = child_node(&tree, "a").attr.ino.0;
        let b = child_node(&tree, "b").attr.ino.0;
        tree.bump_open(a).unwrap();
        tree.bump_open(a).unwrap();
        assert!(!tree.release_open(a));
        tree.read_file(a, 1, 3, |first| {
            let first = first.unwrap();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    tree.read_file(b, 2, 2, |second| assert_eq!(second.unwrap(), b"av"));
                    assert!(!tree.release_open(a));
                });
            });
            assert_eq!(first, b"lph");
        });
        tree.read_file(a, u64::MAX, u32::MAX, |result| {
            assert!(result.unwrap().is_empty());
        });
        tree.read_file(a, 2, 0, |result| assert!(result.unwrap().is_empty()));
    }

    #[test]
    fn solid_reads_replay_backwards_and_switch_blocks_after_close() {
        let dir = TempDir::new().unwrap();
        let block = |names: [&str; 3]| {
            ArchivePart::Solid(
                WriteOptions::builder()
                    .compression(Compression::ZSTANDARD)
                    .build(),
                names
                    .into_iter()
                    .map(|n| store_file(n, n.as_bytes()))
                    .collect(),
            )
        };
        let path = create_parts_archive(
            &dir,
            "blocks.pna",
            vec![block(["a", "b", "c"]), block(["d", "e", "f"])],
        );
        let tree = load_lazy(&path, None).unwrap();
        for name in ["a", "c", "b", "f", "d", "e", "a", "b"] {
            let ino = child_node(&tree, name).attr.ino.0;
            tree.bump_open(ino).unwrap();
            assert_eq!(read_node_data(&tree, ino), name.as_bytes());
            assert!(!tree.release_open(ino));
        }
    }

    #[test]
    fn load_lazy_solid_hardlink_with_duplicate_name_preserves_file_body() {
        let dir = TempDir::new().unwrap();
        let link = HardLinkEntryBuilder::new(
            EntryName::from_lossy("file.txt"),
            EntryReference::from_lossy("target.txt"),
        )
        .unwrap()
        .build()
        .unwrap();
        let path = create_parts_archive(
            &dir,
            "solid-hardlink-collision.pna",
            vec![ArchivePart::Solid(
                WriteOptions::builder()
                    .compression(Compression::ZSTANDARD)
                    .build(),
                vec![
                    store_file("target.txt", b"target body"),
                    store_file("file.txt", b"hello"),
                    link,
                    store_file("sibling.txt", b"sibling"),
                ],
            )],
        );

        let eager = load(&path, None).unwrap();
        // The deferred hardlink cannot replace an existing file.
        let file = child_node(&eager, "file.txt");
        assert_ne!(file.attr.ino, child_node(&eager, "target.txt").attr.ino);
        assert_eq!(file.attr.nlink, 1);
        assert_eq!(file.attr.size, 5);
        assert_eq!(read_node_data(&eager, file.attr.ino.0), b"hello");

        // Reading a sibling first must not change which physical member is selected.
        for first in ["file.txt", "sibling.txt"] {
            let lazy = load_lazy(&path, None).unwrap();
            let ino = child_node(&lazy, first).attr.ino.0;
            assert_eq!(read_node_data(&lazy, ino), read_node_data(&eager, ino));
            for name in ["target.txt", "file.txt", "sibling.txt"] {
                let expected = child_node(&eager, name);
                let actual = child_node(&lazy, name);
                assert!(lazy.is_lazy(actual.attr.ino.0));
                assert_eq!(actual.attr.size, expected.attr.size);
                assert_eq!(actual.attr.nlink, expected.attr.nlink);
                assert_eq!(
                    read_node_data(&lazy, actual.attr.ino.0),
                    read_node_data(&eager, expected.attr.ino.0),
                    "{name}, first read: {first}"
                );
            }
        }
    }

    #[test]
    fn load_lazy_solid_block_with_dir_and_symlink_members() {
        // Only FILE members become lazy; directory and symlink members
        // of a solid block must materialize eagerly, exactly as the
        // eager loader builds them.
        let dir = TempDir::new().unwrap();
        let dir_entry = DirEntryBuilder::new(pna::EntryName::from_lossy("d"))
            .build()
            .unwrap();
        let link_entry = SymlinkEntryBuilder::new(
            pna::EntryName::from_lossy("d/link"),
            EntryReference::from_lossy("f.txt"),
        )
        .unwrap()
        .build()
        .unwrap();
        let path = create_parts_archive(
            &dir,
            "mixed-solid.pna",
            vec![ArchivePart::Solid(
                WriteOptions::builder()
                    .compression(Compression::ZSTANDARD)
                    .build(),
                vec![dir_entry, link_entry, store_file("d/f.txt", b"content")],
            )],
        );
        for lazy in [false, true] {
            let tree = if lazy {
                load_lazy(&path, None).unwrap()
            } else {
                load(&path, None).unwrap()
            };
            let d = child_node(&tree, "d");
            assert!(
                matches!(d.content, FsContent::Directory(_)),
                "lazy={lazy}: dir member must be a directory"
            );
            let d_ino = d.attr.ino.0;
            let link = tree
                .lookup_child(d_ino, std::ffi::OsStr::new("link"))
                .expect("link member missing");
            match &link.content {
                FsContent::Symlink(t) => {
                    assert_eq!(t, std::ffi::OsStr::new("f.txt"), "lazy={lazy}");
                }
                _ => panic!("lazy={lazy}: link member must be a symlink"),
            }
            let f = tree
                .lookup_child(d_ino, std::ffi::OsStr::new("f.txt"))
                .expect("file member missing");
            let f_ino = f.attr.ino.0;
            assert_eq!(tree.is_lazy(f_ino), lazy, "file member laziness");
            assert_eq!(read_node_data(&tree, f_ino), b"content");
        }
    }

    #[test]
    fn load_lazy_encrypted_solid_block() {
        let dir = TempDir::new().unwrap();
        let block_opts = WriteOptions::builder()
            .compression(Compression::ZSTANDARD)
            .encryption(Encryption::AES)
            .password(Some("pw"))
            .try_build()
            .unwrap();
        let path = create_parts_archive(
            &dir,
            "enc-solid.pna",
            vec![ArchivePart::Solid(
                block_opts,
                vec![store_file("e1.txt", b"one"), store_file("e2.txt", b"two")],
            )],
        );
        let tree = load_lazy(&path, Some("pw".to_string())).unwrap();
        let ino1 = child_node(&tree, "e1.txt").attr.ino.0;
        let ino2 = child_node(&tree, "e2.txt").attr.ino.0;
        assert!(tree.is_lazy(ino1) && tree.is_lazy(ino2));
        assert!(
            tree.is_lazy(ino2),
            "reading one member must not materialize siblings"
        );
        assert_eq!(read_node_data(&tree, ino1), b"one");
        assert_eq!(read_node_data(&tree, ino2), b"two");
        // Without the password the load-time size measurement cannot
        // decode the block, so the load fails — as the eager load does.
        assert!(load_lazy(&path, None).is_err());
        assert!(load(&path, None).is_err());
    }

    #[test]
    fn save_rejects_unmaterialized_lazy_tree() {
        let dir = TempDir::new().unwrap();
        let path = create_plain_archive(&dir, "s.pna", &[("f.txt", b"data")]);
        let tree = load_lazy(&path, None).unwrap();
        let err = save(&tree).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
