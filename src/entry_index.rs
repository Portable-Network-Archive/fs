//! Random-access locators for the immutable image of a read-only mount.

use pna::{Archive, Chunk, ChunkType, NormalEntry, RawChunk, ReadOptions, SolidEntry};
use std::io::{self, Read};
use std::sync::{Arc, mpsc};
use std::thread;

/// A normal file starts at its entry header; a solid member is identified by
/// its position among *all* entries in its block, including links and directories.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum EntryLocator {
    Normal {
        offset: usize,
    },
    SolidMember {
        block_offset: usize,
        member_index: usize,
    },
}

type Run<'a> = Vec<RawChunk<&'a [u8]>>;

pub(crate) struct ChunkRuns<'a> {
    remaining: &'a [u8],
    image_len: usize,
}

impl<'a> ChunkRuns<'a> {
    pub(crate) fn new(image: &'a [u8]) -> io::Result<Self> {
        Ok(Self {
            remaining: Archive::read_header_from_slice(image)?.into_inner(),
            image_len: image.len(),
        })
    }

    pub(crate) fn next_run(&mut self) -> io::Result<Option<(usize, Run<'a>)>> {
        let mut chunks = Vec::new();
        let mut start = 0;
        loop {
            let offset = self.image_len - self.remaining.len();
            let (chunk, rest) = pna::bytes::read_chunk(self.remaining, u32::MAX)?;
            // Match entries_slice: ANXT may occur within a run, and AEND
            // discards any incomplete entry before it.
            if chunk.ty() == ChunkType::AEND {
                return Ok(None);
            }
            self.remaining = rest;
            if chunk.ty() == ChunkType::ANXT {
                continue;
            }
            if chunks.is_empty() {
                start = offset;
            }
            let last = matches!(chunk.ty(), ChunkType::FEND | ChunkType::SEND);
            chunks.push(chunk);
            if last {
                if !matches!(chunks[0].ty(), ChunkType::FHED | ChunkType::SHED) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid entry"));
                }
                return Ok(Some((start, chunks)));
            }
        }
    }
}

fn read_run(image: &[u8], offset: usize) -> io::Result<Run<'_>> {
    let mut runs = ChunkRuns {
        remaining: image.get(offset..).ok_or(io::ErrorKind::UnexpectedEof)?,
        image_len: image.len(),
    };
    match runs.next_run()? {
        Some((start, run)) if start == offset => Ok(run),
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}

fn read_body<T: AsRef<[u8]>>(
    entry: NormalEntry<T>,
    opts: &ReadOptions,
    size: usize,
) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    body.try_reserve_exact(size).map_err(io::Error::other)?;
    entry.reader(opts)?.read_to_end(&mut body)?;
    Ok(body)
}

fn read_member(
    entries: &mut impl Iterator<Item = io::Result<NormalEntry>>,
    skip: usize,
    opts: &ReadOptions,
    size: usize,
) -> io::Result<Vec<u8>> {
    // Skip the outer frames without decoding unrelated inner payloads.
    let entry = entries.nth(skip).ok_or(io::ErrorKind::UnexpectedEof)??;
    read_body(entry, opts, size)
}

pub(crate) fn decode_locator(
    image: &[u8],
    locator: &EntryLocator,
    password: Option<&[u8]>,
    size: usize,
) -> io::Result<Vec<u8>> {
    let opts = ReadOptions::with_password(password);
    match *locator {
        EntryLocator::Normal { offset } => {
            let entry = NormalEntry::parse_chunks(read_run(image, offset)?)?;
            read_body(entry, &opts, size)
        }
        EntryLocator::SolidMember {
            block_offset,
            member_index,
        } => {
            let block = SolidEntry::parse_chunks(read_run(image, block_offset)?)?;
            read_member(&mut block.entries(&opts)?, member_index, &opts, size)
        }
    }
}

/// `SolidEntry::entries` borrows the block. Keep both on one stack so
/// consecutive requests can share the decoder without buffering the block.
pub(crate) struct SolidCursor {
    requests: Option<mpsc::SyncSender<(usize, usize)>>,
    replies: mpsc::Receiver<io::Result<Vec<u8>>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl SolidCursor {
    pub(crate) fn new(
        image: Arc<Vec<u8>>,
        block_offset: usize,
        password: Option<Vec<u8>>,
    ) -> io::Result<Self> {
        let (requests, receiver) = mpsc::sync_channel::<(usize, usize)>(0);
        let (sender, replies) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("pnafs-solid".into())
            .spawn(move || {
                let Ok(block) = read_run(&image, block_offset).and_then(SolidEntry::parse_chunks)
                else {
                    return;
                };
                let opts = ReadOptions::with_password(password.as_deref());
                let Ok(mut entries) = block.entries(&opts) else {
                    return;
                };
                let mut next = 0;
                for (index, size) in receiver {
                    if index < next {
                        let Ok(restarted) = block.entries(&opts) else {
                            return;
                        };
                        entries = restarted;
                        next = 0;
                    }
                    let result = read_member(&mut entries, index - next, &opts, size);
                    let failed = result.is_err();
                    if sender.send(result).is_err() || failed {
                        return;
                    }
                    next = index + 1;
                }
            })?;
        Ok(Self {
            requests: Some(requests),
            replies,
            worker: Some(worker),
        })
    }

    /// A disconnected worker falls back to the same synchronous reader.
    pub(crate) fn read(&mut self, index: usize, size: usize) -> Option<io::Result<Vec<u8>>> {
        self.requests.as_ref()?.send((index, size)).ok()?;
        self.replies.recv().ok()
    }
}

impl Drop for SolidCursor {
    fn drop(&mut self) {
        self.requests.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pna::{
        Archive, Compression, Encryption, FileEntryBuilder, SolidEntryBuilder, WriteOptions,
    };
    use std::io::{Cursor, Write as _};

    fn payload(seed: u8, len: usize) -> Vec<u8> {
        (0..len).map(|i| seed ^ (i % 251) as u8).collect()
    }

    fn file(name: &str, data: &[u8], options: WriteOptions) -> io::Result<NormalEntry> {
        let mut b = FileEntryBuilder::new_with_options(name.into(), options)?;
        b.write_all(data)?;
        b.build()
    }

    fn zstd() -> WriteOptions {
        WriteOptions::builder()
            .compression(Compression::ZSTANDARD)
            .build()
    }

    /// Builds an archive holding a plain file, a solid block of two
    /// files, an encrypted file, and a trailing plain file.
    fn sample_archive() -> io::Result<Vec<u8>> {
        let mut ar = Archive::write_header(Vec::new())?;
        ar.add_entry(file("a.txt", b"alpha", WriteOptions::store())?)?;
        let mut solid = SolidEntryBuilder::new(zstd())?;
        solid.add_entry(file("s1.txt", b"solid one", WriteOptions::store())?)?;
        solid.add_entry(file(
            "s2.bin",
            &payload(0x77, 40_000),
            WriteOptions::store(),
        )?)?;
        ar.add_entry(solid.build()?)?;
        let enc = WriteOptions::builder()
            .compression(Compression::ZSTANDARD)
            .encryption(Encryption::AES)
            .password(Some("pw"))
            .try_build()?;
        ar.add_entry(file("secret.bin", &payload(0x42, 10_000), enc)?)?;
        ar.add_entry(file("z.txt", b"omega", WriteOptions::store())?)?;
        ar.finalize()
    }

    /// Sequential decode of the same archive via the high-level API —
    /// the ground truth every random-access result must match.
    fn sequential(data: &[u8]) -> io::Result<Vec<(String, Vec<u8>)>> {
        let opts = ReadOptions::with_password(Some("pw"));
        let mut ar = Archive::read_header(Cursor::new(data))?;
        let mut out = Vec::new();
        for entry in ar.entries_with_options(&opts) {
            let entry = entry?;
            let mut body = Vec::new();
            entry.reader(&opts)?.read_to_end(&mut body)?;
            out.push((entry.header().path().to_string(), body));
        }
        Ok(out)
    }

    #[test]
    fn runs_are_in_archive_order_with_entry_headers_first() -> io::Result<()> {
        let data = sample_archive()?;
        let mut runs = ChunkRuns::new(&data)?;
        let mut kinds = Vec::new();
        let mut prev_end = 0;
        while let Some((offset, chunks)) = runs.next_run()? {
            assert!(offset >= prev_end, "runs must not overlap or go backwards");
            prev_end = offset;
            kinds.push(chunks[0].ty());
        }
        assert_eq!(
            kinds,
            [
                ChunkType::FHED,
                ChunkType::SHED,
                ChunkType::FHED,
                ChunkType::FHED
            ]
        );
        Ok(())
    }

    #[test]
    fn decode_locator_reproduces_sequential_decode_in_reverse_order() -> io::Result<()> {
        let data = sample_archive()?;
        // Record a locator per file the way load_lazy does: normal runs
        // map to themselves, solid members share the block offset.
        let mut locators = Vec::new();
        let mut runs = ChunkRuns::new(&data)?;
        while let Some((offset, chunks)) = runs.next_run()? {
            if chunks[0].ty() == ChunkType::FHED {
                let entry = NormalEntry::parse_chunks(chunks)?;
                locators.push((
                    entry.header().path().to_string(),
                    EntryLocator::Normal { offset },
                ));
            } else {
                let solid = SolidEntry::parse_chunks(chunks)?;
                let opts = ReadOptions::with_password(Some("pw"));
                for (member_index, entry) in solid.entries(&opts)?.enumerate() {
                    let entry = entry?;
                    locators.push((
                        entry.header().path().to_string(),
                        EntryLocator::SolidMember {
                            block_offset: offset,
                            member_index,
                        },
                    ));
                }
            }
        }

        let truth = sequential(&data)?;
        assert_eq!(locators.len(), truth.len());
        // Fetch in reverse order to prove no dependence on scan order.
        let mut got: Vec<(String, Vec<u8>)> = Vec::new();
        for (name, locator) in locators.iter().rev() {
            let body = decode_locator(
                &data,
                locator,
                Some(b"pw"),
                truth.iter().find(|(n, _)| n == name).unwrap().1.len(),
            )?;
            got.push((name.clone(), body));
        }
        got.sort();
        let mut truth = truth;
        truth.sort();
        assert_eq!(got, truth);
        Ok(())
    }

    #[test]
    fn solid_cursor_resumes_rewinds_and_releases_its_snapshot() -> io::Result<()> {
        let mut archive = Archive::write_header(Vec::new())?;
        let mut block = SolidEntryBuilder::new(zstd())?;
        for n in 0..4 {
            block.add_entry(file(&n.to_string(), &[n], WriteOptions::store())?)?;
        }
        archive.add_entry(block.build()?)?;
        let image = Arc::new(archive.finalize()?);
        let offset = ChunkRuns::new(&image)?.next_run()?.unwrap().0;
        let mut cursor = SolidCursor::new(Arc::clone(&image), offset, None)?;
        for index in [0, 2, 3, 1, 0] {
            assert_eq!(cursor.read(index, 1).unwrap()?, [index as u8]);
        }
        drop(cursor);
        assert_eq!(Arc::strong_count(&image), 1);

        let mut bad = SolidCursor::new(Arc::clone(&image), image.len(), None)?;
        assert!(bad.read(0, 1).is_none());
        drop(bad);
        assert_eq!(Arc::strong_count(&image), 1);
        Ok(())
    }

    #[test]
    fn anxt_before_aend_is_skipped_like_the_sequential_iterator() -> io::Result<()> {
        let data = sample_archive()?;
        // Locate the AEND chunk by walking chunk framing from the
        // signature, then splice an ANXT chunk in front of it — the
        // layout a split archive's part file ends with.
        let mut cur = Cursor::new(&data);
        pna::io::read_signature(&mut cur)?;
        let aend_offset = loop {
            let pos = cur.position();
            let chunk = pna::io::read_chunk(&mut cur, u32::MAX)?;
            if chunk.ty() == ChunkType::AEND {
                break pos;
            }
        };
        let mut anxt = Vec::new();
        pna::io::write_chunk(&mut anxt, RawChunk::from_data(ChunkType::ANXT, Vec::new()))?;
        let mut spliced = data[..aend_offset as usize].to_vec();
        spliced.extend_from_slice(&anxt);
        spliced.extend_from_slice(&data[aend_offset as usize..]);

        let mut runs = ChunkRuns::new(&spliced)?;
        let mut count = 0;
        while runs.next_run()?.is_some() {
            count += 1;
        }
        assert_eq!(count, 4, "ANXT must not create or destroy entry runs");
        Ok(())
    }

    /// Splits an archive image into `(offset, serialized chunk)` pairs.
    fn chunk_layout(data: &[u8]) -> io::Result<Vec<(u64, ChunkType, Vec<u8>)>> {
        let mut cur = Cursor::new(data);
        pna::io::read_signature(&mut cur)?;
        let mut out = Vec::new();
        loop {
            let pos = cur.position();
            let chunk = pna::io::read_chunk(&mut cur, u32::MAX)?;
            let ty = chunk.ty();
            let mut bytes = Vec::new();
            pna::io::write_chunk(&mut bytes, chunk)?;
            out.push((pos, ty, bytes));
            if ty == ChunkType::AEND {
                return Ok(out);
            }
        }
    }

    fn reassemble(parts: &[Vec<u8>]) -> Vec<u8> {
        let mut out = b"\x89PNA\r\n\x1a\n".to_vec();
        for p in parts {
            out.extend_from_slice(p);
        }
        out
    }

    #[test]
    fn anxt_inside_a_run_is_stepped_over() -> io::Result<()> {
        // libpna's iterator excludes ANXT from entry chunks wherever it
        // appears; a run carrying one mid-stream must scan and decode
        // exactly like the run without it.
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let first_fhed = layout
            .iter()
            .position(|(_, t, _)| *t == ChunkType::FHED)
            .unwrap();
        let mut anxt = Vec::new();
        pna::io::write_chunk(&mut anxt, RawChunk::from_data(ChunkType::ANXT, Vec::new()))?;
        let mut parts: Vec<Vec<u8>> = layout.iter().map(|(_, _, b)| b.clone()).collect();
        parts.insert(first_fhed + 1, anxt);
        let spliced = reassemble(&parts);

        let mut runs = ChunkRuns::new(&spliced)?;
        let mut kinds = Vec::new();
        while let Some((offset, chunks)) = runs.next_run()? {
            kinds.push(chunks[0].ty());
            assert!(
                chunks.iter().all(|c| c.ty() != ChunkType::ANXT),
                "ANXT must not join the run at offset {offset}"
            );
        }
        assert_eq!(kinds.len(), 4);
        assert_eq!(sequential(&spliced)?, sequential(&data)?);
        Ok(())
    }

    #[test]
    fn phsf_before_fhed_is_rejected_like_the_sequential_iterator() -> io::Result<()> {
        // Move the encrypted entry's PHSF chunk in front of its FHED.
        // libpna's entry parser rejects this layout ("invalid entry"),
        // so ChunkRuns must fail too rather than invent a locator for
        // a run the eager loader cannot read.
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let phsf = layout
            .iter()
            .position(|(_, t, _)| *t == ChunkType::PHSF)
            .unwrap();
        let fhed = layout
            .iter()
            .position(|(_, t, _)| *t == ChunkType::FHED)
            .unwrap();
        assert!(fhed < phsf);
        let mut parts: Vec<Vec<u8>> = layout.iter().map(|(_, _, b)| b.clone()).collect();
        let phsf_bytes = parts.remove(phsf);
        parts.insert(fhed, phsf_bytes);
        let spliced = reassemble(&parts);

        assert!(
            sequential(&spliced).is_err(),
            "eager ground truth: the sequential iterator must reject this too"
        );
        let mut runs = ChunkRuns::new(&spliced)?;
        assert!(
            runs.next_run().is_err(),
            "a PHSF lead-in must not start a run"
        );
        Ok(())
    }

    #[test]
    fn stray_chunk_between_entries_is_rejected() -> io::Result<()> {
        // An ancillary chunk between two entries is glued into the
        // following entry by libpna's iterator and rejected there;
        // ChunkRuns rejects it at top level. Either way the load fails.
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let first_fend = layout
            .iter()
            .position(|(_, t, _)| *t == ChunkType::FEND)
            .unwrap();
        let mut anc = Vec::new();
        pna::io::write_chunk(
            &mut anc,
            RawChunk::from_data(
                unsafe { ChunkType::from_unchecked(*b"cmNT") },
                b"hi".to_vec(),
            ),
        )?;
        let mut parts: Vec<Vec<u8>> = layout.iter().map(|(_, _, b)| b.clone()).collect();
        parts.insert(first_fend + 1, anc);
        let spliced = reassemble(&parts);

        assert!(
            sequential(&spliced).is_err(),
            "eager ground truth: the sequential iterator must reject this too"
        );
        let mut runs = ChunkRuns::new(&spliced)?;
        assert!(runs.next_run()?.is_some(), "first entry still scans");
        assert!(
            runs.next_run().is_err(),
            "stray chunk must fail the scan instead of being skipped"
        );
        Ok(())
    }

    #[test]
    fn aend_cutting_a_run_short_ends_iteration() -> io::Result<()> {
        // Keep the first entry and the start of the second, then append
        // AEND: the partial run is discarded, mirroring libpna.
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let fends: Vec<usize> = layout
            .iter()
            .enumerate()
            .filter(|(_, (_, t, _))| *t == ChunkType::FEND)
            .map(|(i, _)| i)
            .collect();
        let mut parts: Vec<Vec<u8>> = layout[..=fends[0]]
            .iter()
            .map(|(_, _, b)| b.clone())
            .collect();
        parts.push(layout[fends[0] + 1].2.clone()); // header chunk of run 2, unterminated
        let aend = layout.last().unwrap().2.clone();
        parts.push(aend);
        let spliced = reassemble(&parts);

        let mut runs = ChunkRuns::new(&spliced)?;
        assert!(runs.next_run()?.is_some(), "complete entry survives");
        assert!(
            runs.next_run()?.is_none(),
            "partial run is discarded at AEND"
        );
        Ok(())
    }

    #[test]
    fn mismatched_terminator_is_collected_for_the_parser_to_reject() -> io::Result<()> {
        // The first entry is closed by SEND instead of FEND. libpna's
        // iterator ends the raw item at SEND all the same, and its
        // entry parser rejects the run — so the sequential load fails.
        // ChunkRuns must likewise surface the run (not swallow it at
        // the following AEND, which would silently lose the entry).
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let fend = layout
            .iter()
            .position(|(_, t, _)| *t == ChunkType::FEND)
            .unwrap();
        let mut send = Vec::new();
        pna::io::write_chunk(&mut send, RawChunk::from_data(ChunkType::SEND, Vec::new()))?;
        let mut parts: Vec<Vec<u8>> = layout.iter().map(|(_, _, b)| b.clone()).collect();
        parts[fend] = send;
        let spliced = reassemble(&parts);

        assert!(
            sequential(&spliced).is_err(),
            "eager ground truth: this archive must fail to load"
        );
        let mut runs = ChunkRuns::new(&spliced)?;
        let (_, chunks) = runs
            .next_run()?
            .expect("the mismatched run must surface, not be discarded");
        assert_eq!(chunks.last().map(Chunk::ty), Some(ChunkType::SEND));
        assert!(
            NormalEntry::parse_chunks(chunks).is_err(),
            "the entry parser must reject the mismatched run"
        );
        Ok(())
    }

    #[test]
    fn trailing_junk_before_aend_is_discarded() -> io::Result<()> {
        // An FDAT chunk and a duplicate AHED after the last entry,
        // before AEND: libpna accumulates and discards them at AEND,
        // so the archive loads fine. ChunkRuns must do the same
        // instead of failing the whole scan.
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let aend_pos = layout.len() - 1;
        let mut junk = Vec::new();
        pna::io::write_chunk(
            &mut junk,
            RawChunk::from_data(ChunkType::FDAT, b"junk".to_vec()),
        )?;
        let mut parts: Vec<Vec<u8>> = layout.iter().map(|(_, _, b)| b.clone()).collect();
        parts.insert(aend_pos, layout[0].2.clone()); // duplicate AHED
        parts.insert(aend_pos, junk); // FDAT junk
        let spliced = reassemble(&parts);

        let mut runs = ChunkRuns::new(&spliced)?;
        let mut count = 0;
        while runs.next_run()?.is_some() {
            count += 1;
        }
        assert_eq!(count, 4, "junk must not create or destroy entry runs");
        assert_eq!(sequential(&spliced)?.len(), sequential(&data)?.len());
        Ok(())
    }

    #[test]
    fn chunk_declaring_more_than_the_image_holds_is_rejected() -> io::Result<()> {
        // Inflate the first FDAT chunk's length field far beyond the
        // image size. The bounded reader must reject it from the frame
        // header alone, like the slice-based eager reader, instead of
        // attempting a multi-gigabyte allocation first.
        let data = sample_archive()?;
        let layout = chunk_layout(&data)?;
        let fdat = layout
            .iter()
            .find(|(_, t, _)| *t == ChunkType::FDAT)
            .unwrap();
        let mut evil = data.clone();
        evil[fdat.0 as usize..fdat.0 as usize + 4].copy_from_slice(&0xFFFF_FFF0u32.to_be_bytes());

        let mut runs = ChunkRuns::new(&evil)?;
        assert!(
            runs.next_run().is_err(),
            "an over-declared chunk length must fail the scan"
        );
        Ok(())
    }

    #[test]
    fn read_run_rejects_offset_that_is_not_a_run_start() -> io::Result<()> {
        let data = sample_archive()?;
        // Offset 0 is the PNA signature, not a chunk run.
        assert!(read_run(&data, 0).is_err());
        // The AHED chunk (right after the signature) is not an entry run.
        assert!(read_run(&data, 8).is_err());
        Ok(())
    }

    #[test]
    fn truncated_image_errors_instead_of_panicking() -> io::Result<()> {
        let data = sample_archive()?;
        let half = &data[..data.len() / 2];
        let mut runs = ChunkRuns::new(half)?;
        let mut result = Ok(());
        loop {
            match runs.next_run() {
                Ok(Some(_)) => continue,
                Ok(None) => break,
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        assert!(result.is_err(), "truncated archive must not scan cleanly");
        Ok(())
    }
}
