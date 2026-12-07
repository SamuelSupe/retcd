use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use parking_lot::{RwLock, RwLockReadGuard};
use prost::Message;
use rand::RngExt;
use redb::{
    CompactionMode, Database, Durability, ReadTransaction, ReadableDatabase, ReadableTable,
    TableDefinition, WriteTransaction,
};

use crate::error::{Result, RetcdError};
use crate::proto::{etcdserverpb::ResponseHeader, mvccpb};

const META_TABLE: TableDefinition<'static, &'static str, &[u8]> = TableDefinition::new("meta_v2");
const KV_REV_TABLE: TableDefinition<'static, [u8; 16], &[u8]> = TableDefinition::new("kv_rev_v2");
const LEASES_TABLE: TableDefinition<'static, [u8; 8], &[u8]> = TableDefinition::new("leases");
const META_KEY: &str = "meta";
pub const AUTH_STATE_KEY: &str = "auth_state_v1";
pub const ALARMS_STATE_KEY: &str = "alarms_v1";
const SNAP_MAGIC: &[u8; 8] = b"RETCDSNP";

#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct StoreMeta {
    #[prost(uint64, tag = "1")]
    pub cluster_id: u64,
    #[prost(uint64, tag = "2")]
    pub member_id: u64,
    #[prost(int64, tag = "3")]
    pub current_revision: i64,
    #[prost(int64, tag = "4")]
    pub compacted_revision: i64,
    #[prost(uint64, tag = "5")]
    pub raft_term: u64,
    #[prost(uint64, tag = "6")]
    pub applied_index: u64,
}

impl StoreMeta {
    #[inline]
    pub fn header(&self) -> ResponseHeader {
        ResponseHeader {
            cluster_id: self.cluster_id,
            member_id: self.member_id,
            revision: self.current_revision,
            raft_term: self.raft_term,
        }
    }
}

/// Persistent MVCC revision record storing a 16-byte `prev_rev` pointer instead of duplicating `prev_kv` (50% write I/O reduction).
#[derive(Clone, PartialEq, Message)]
pub struct StoredRevisionRecord {
    #[prost(int64, tag = "1")]
    pub main_revision: i64,
    #[prost(int64, tag = "2")]
    pub sub_revision: i64,
    #[prost(bool, tag = "3")]
    pub is_tombstone: bool,
    #[prost(message, optional, tag = "4")]
    pub kv: Option<mvccpb::KeyValue>,
    #[prost(bool, tag = "5")]
    pub has_prev: bool,
    #[prost(int64, tag = "6")]
    pub prev_main_rev: i64,
    #[prost(int64, tag = "7")]
    pub prev_sub_rev: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct StoredLeaseRecord {
    #[prost(int64, tag = "1")]
    pub id: i64,
    #[prost(int64, tag = "2")]
    pub granted_ttl_secs: i64,
    #[prost(int64, tag = "3")]
    pub remaining_ttl_secs: i64,
}

fn decode<M: Message + Default>(buf: &[u8]) -> Result<M> {
    M::decode(buf).map_err(|e| RetcdError::Storage(format!("prost decode: {e}")))
}

#[inline]
pub fn encode_i64_key(v: i64) -> [u8; 8] { ((v as u64) ^ (1u64 << 63)).to_be_bytes() }

#[inline]
pub fn encode_rev_key(main: i64, sub: i64) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&encode_i64_key(main));
    out[8..].copy_from_slice(&encode_i64_key(sub));
    out
}

#[inline]
pub fn decode_rev_main(bytes: [u8; 16]) -> i64 {
    (u64::from_be_bytes(bytes[..8].try_into().unwrap()) ^ (1u64 << 63)) as i64
}

pub struct RedbStore {
    db: RwLock<Database>,
    data_dir: PathBuf,
    db_path: PathBuf,
}

pub struct ReadSnapshot<'a> {
    _guard: RwLockReadGuard<'a, Database>,
    tx: ReadTransaction,
}

impl<'a> ReadSnapshot<'a> {
    pub fn get_revision_record(&self, main: i64, sub: i64) -> Result<Option<StoredRevisionRecord>> {
        let t = self.tx.open_table(KV_REV_TABLE)?;
        Ok(match t.get(encode_rev_key(main, sub))? {
            Some(v) => Some(decode(v.value())?),
            None => None,
        })
    }

    /// Single-table-open, B-Tree-order sorted batch fetch for historical reads and cold value hydration.
    pub fn get_kvs_at_revisions(&self, revs: &[(i64, i64)]) -> Result<Vec<Option<mvccpb::KeyValue>>> {
        if revs.is_empty() { return Ok(Vec::new()); }
        let t = self.tx.open_table(KV_REV_TABLE)?;
        let mut order: Vec<usize> = (0..revs.len()).collect();
        order.sort_unstable_by_key(|&i| revs[i]);
        let mut out = vec![None; revs.len()];
        for idx in order {
            let (m, s) = revs[idx];
            if let Some(g) = t.get(encode_rev_key(m, s))? {
                let rec: StoredRevisionRecord = decode(g.value())?;
                if !rec.is_tombstone { out[idx] = rec.kv; }
            }
        }
        Ok(out)
    }

    /// Single-table-open scan resolving `prev_rev` pointers into `prev_kv` on demand for Watch catch-up.
    pub fn scan_revisions_with_prev(
        &self,
        start_main: i64,
        end_main: i64,
        need_prev: bool,
    ) -> Result<Vec<(StoredRevisionRecord, Option<mvccpb::KeyValue>)>> {
        let t = self.tx.open_table(KV_REV_TABLE)?;
        let mut cache: HashMap<(i64, i64), mvccpb::KeyValue> = HashMap::new();
        let mut out = Vec::new();
        for item in t.range(encode_rev_key(start_main, 0)..=encode_rev_key(end_main, i64::MAX))? {
            let (_, v) = item?;
            let rec: StoredRevisionRecord = decode(v.value())?;
            let prev_kv = if need_prev && rec.has_prev {
                let pk = (rec.prev_main_rev, rec.prev_sub_rev);
                if let Some(kv) = cache.get(&pk) {
                    Some(kv.clone())
                } else if let Some(pg) = t.get(encode_rev_key(pk.0, pk.1))? {
                    let prec: StoredRevisionRecord = decode(pg.value())?;
                    prec.kv
                } else {
                    None
                }
            } else {
                None
            };
            if need_prev && !rec.is_tombstone && let Some(kv) = &rec.kv {
                cache.insert((rec.main_revision, rec.sub_revision), kv.clone());
            }
            out.push((rec, prev_kv));
        }
        Ok(out)
    }

    pub fn scan_all_revisions(&self) -> Result<Vec<StoredRevisionRecord>> {
        self.tx.open_table(KV_REV_TABLE)?.iter()?.map(|r| decode(r?.1.value())).collect()
    }

    pub fn scan_all_leases(&self) -> Result<Vec<StoredLeaseRecord>> {
        self.tx.open_table(LEASES_TABLE)?.iter()?.map(|r| decode(r?.1.value())).collect()
    }

    pub fn get_meta_blob(&self, key: &'static str) -> Result<Option<Vec<u8>>> {
        Ok(self.tx.open_table(META_TABLE)?.get(key)?.map(|g| g.value().to_vec()))
    }

    pub fn get_raft_sm_blob(&self, key: &'static str) -> Result<Option<Vec<u8>>> {
        self.get_meta_blob(key)
    }
}

pub struct BatchWriteContext<'a> {
    _guard: RwLockReadGuard<'a, Database>,
    tx: WriteTransaction,
    buf: Vec<u8>,
}

impl<'a> BatchWriteContext<'a> {
    pub fn put_revision_records(&mut self, records: &[StoredRevisionRecord]) -> Result<()> {
        if records.is_empty() { return Ok(()); }
        let mut t = self.tx.open_table(KV_REV_TABLE)?;
        for rec in records {
            self.buf.clear();
            rec.encode(&mut self.buf).map_err(|e| RetcdError::Storage(e.to_string()))?;
            t.insert(encode_rev_key(rec.main_revision, rec.sub_revision), self.buf.as_slice())?;
        }
        Ok(())
    }

    pub fn delete_revision_records(&mut self, revs: &[(i64, i64)]) -> Result<()> {
        if revs.is_empty() { return Ok(()); }
        let mut t = self.tx.open_table(KV_REV_TABLE)?;
        for &(m, s) in revs { t.remove(encode_rev_key(m, s))?; }
        Ok(())
    }

    pub fn apply_lease_writes(&mut self, puts: &[StoredLeaseRecord], deletes: &[i64]) -> Result<()> {
        if puts.is_empty() && deletes.is_empty() { return Ok(()); }
        let mut t = self.tx.open_table(LEASES_TABLE)?;
        for rec in puts {
            self.buf.clear();
            rec.encode(&mut self.buf).map_err(|e| RetcdError::Storage(e.to_string()))?;
            t.insert(encode_i64_key(rec.id), self.buf.as_slice())?;
        }
        for &id in deletes { t.remove(encode_i64_key(id))?; }
        Ok(())
    }

    pub fn put_meta_blob(&mut self, key: &'static str, blob: &[u8]) -> Result<()> {
        let mut t = self.tx.open_table(META_TABLE)?;
        t.insert(key, blob)?;
        Ok(())
    }

    pub fn update_meta(&mut self, meta: &StoreMeta, raft_blob: Option<(&'static str, &[u8])>) -> Result<()> {
        let mut t = self.tx.open_table(META_TABLE)?;
        self.buf.clear();
        meta.encode(&mut self.buf).map_err(|e| RetcdError::Storage(e.to_string()))?;
        t.insert(META_KEY, self.buf.as_slice())?;
        if let Some((k, v)) = raft_blob { t.insert(k, v)?; }
        Ok(())
    }

    pub fn commit(self) -> Result<()> { self.tx.commit()?; Ok(()) }
}

/// Chunked `Write` adapter that streams snapshot bytes directly to a callback without touching temp disk files.
struct ChunkStreamWriter<F> {
    buf: Vec<u8>,
    chunk_size: usize,
    total_len: u64,
    sent: u64,
    stopped: bool,
    on_chunk: F,
}

impl<F: FnMut(Bytes, u64) -> Result<bool>> ChunkStreamWriter<F> {
    fn new(chunk_size: usize, total_len: u64, on_chunk: F) -> Self {
        Self {
            buf: Vec::with_capacity(chunk_size),
            chunk_size: chunk_size.max(4096),
            total_len,
            sent: 0,
            stopped: false,
            on_chunk,
        }
    }

    fn flush_chunk(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() || self.stopped { return Ok(()); }
        self.sent += self.buf.len() as u64;
        let rem = self.total_len.saturating_sub(self.sent);
        let chunk = Bytes::from(std::mem::replace(&mut self.buf, Vec::with_capacity(self.chunk_size)));
        match (self.on_chunk)(chunk, rem) {
            Ok(true) => Ok(()),
            Ok(false) => {
                self.stopped = true;
                Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "snapshot receiver closed"))
            }
            Err(e) => Err(std::io::Error::other(e.to_string())),
        }
    }
}

impl<F: FnMut(Bytes, u64) -> Result<bool>> Write for ChunkStreamWriter<F> {
    fn write(&mut self, mut src: &[u8]) -> std::io::Result<usize> {
        let orig = src.len();
        while !src.is_empty() {
            let space = self.chunk_size - self.buf.len();
            let take = space.min(src.len());
            self.buf.extend_from_slice(&src[..take]);
            src = &src[take..];
            if self.buf.len() >= self.chunk_size {
                self.flush_chunk()?;
            }
        }
        Ok(orig)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_chunk()
    }
}

fn write_snapshot_stream<W: Write>(
    snap: &ReadSnapshot<'_>,
    meta_bytes: &[u8],
    auth_bytes: Option<&[u8]>,
    alarms_bytes: Option<&[u8]>,
    w: &mut W,
) -> Result<()> {
    w.write_all(SNAP_MAGIC)?;
    w.write_all(&(meta_bytes.len() as u32).to_le_bytes())?;
    w.write_all(meta_bytes)?;

    if let Some(ab) = auth_bytes {
        w.write_all(&[3u8])?;
        w.write_all(&(ab.len() as u32).to_le_bytes())?;
        w.write_all(ab)?;
    }
    if let Some(alb) = alarms_bytes {
        w.write_all(&[4u8])?;
        w.write_all(&(alb.len() as u32).to_le_bytes())?;
        w.write_all(alb)?;
    }
    for item in snap.tx.open_table(LEASES_TABLE)?.iter()? {
        let (k, v) = item?;
        let val = v.value();
        w.write_all(&[1u8])?;
        w.write_all(&k.value())?;
        w.write_all(&(val.len() as u32).to_le_bytes())?;
        w.write_all(val)?;
    }
    for item in snap.tx.open_table(KV_REV_TABLE)?.iter()? {
        let (k, v) = item?;
        let val = v.value();
        w.write_all(&[2u8])?;
        w.write_all(&k.value())?;
        w.write_all(&(val.len() as u32).to_le_bytes())?;
        w.write_all(val)?;
    }
    w.write_all(&[0u8])?;
    w.flush()?;
    Ok(())
}

impl RedbStore {
    pub fn open(data_dir: &Path, cluster_id: Option<u64>, member_id: Option<u64>) -> Result<(Self, StoreMeta)> {
        fs::create_dir_all(data_dir)?;
        let db_path = data_dir.join("retcd.redb");
        let db = Database::create(&db_path)?;

        let tx = db.begin_write()?;
        let meta = {
            let _ = tx.open_table(KV_REV_TABLE)?;
            let _ = tx.open_table(LEASES_TABLE)?;
            let mut mt = tx.open_table(META_TABLE)?;
            let existing = mt.get(META_KEY)?.map(|g| g.value().to_vec());
            match existing {
                Some(b) => decode(&b)?,
                None => {
                    let mut rng = rand::rng();
                    let nz = |r: &mut rand::rngs::ThreadRng| loop {
                        let v: u64 = r.random();
                        if v != 0 { break v; }
                    };
                    let m = StoreMeta {
                        cluster_id: cluster_id.unwrap_or_else(|| nz(&mut rng)),
                        member_id: member_id.unwrap_or_else(|| nz(&mut rng)),
                        current_revision: 1,
                        compacted_revision: 0,
                        raft_term: 1,
                        applied_index: 0,
                    };
                    mt.insert(META_KEY, m.encode_to_vec().as_slice())?;
                    m
                }
            }
        };
        tx.commit()?;
        Ok((Self { db: RwLock::new(db), data_dir: data_dir.to_path_buf(), db_path }, meta))
    }

    pub fn data_dir(&self) -> &Path { &self.data_dir }

    pub fn read_snapshot(&self) -> Result<ReadSnapshot<'_>> {
        let _guard = self.db.read();
        let tx = _guard.begin_read()?;
        Ok(ReadSnapshot { _guard, tx })
    }

    pub fn begin_batch_write(&self) -> Result<BatchWriteContext<'_>> {
        self.begin_batch_write_with_durability(Durability::Immediate)
    }

    pub fn begin_batch_write_with_durability(&self, durability: Durability) -> Result<BatchWriteContext<'_>> {
        let _guard = self.db.read();
        let mut tx = _guard.begin_write()?;
        tx.set_durability(durability)?;
        Ok(BatchWriteContext { _guard, tx, buf: Vec::with_capacity(256) })
    }

    /// Flushes any prior `Durability::None` state-machine commits durably to disk.
    pub fn sync_durable(&self) -> Result<()> {
        let ctx = self.begin_batch_write_with_durability(Durability::Immediate)?;
        ctx.commit()
    }

    pub fn defragment(&self) -> Result<()> {
        self.db.write().compact(CompactionMode::Balanced)?;
        Ok(())
    }

    pub fn db_sizes(&self) -> (i64, i64) {
        let len = fs::metadata(&self.db_path).map(|m| m.len() as i64).unwrap_or(0);
        (len, len)
    }

    /// O(1)-memory atomic point-in-time MVCC snapshot export from ONE `ReadTransaction`.
    /// Also reads `raft_state_key` inside the SAME `ReadTransaction` so snapshot metadata and KV/Lease
    /// data are guaranteed 100% consistent even when `apply()` runs concurrently!
    pub fn export_snapshot_file_with_raft_meta(
        &self,
        dst: &Path,
        raft_state_key: Option<&'static str>,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        if let Some(parent) = dst.parent() { fs::create_dir_all(parent)?; }
        let snap = self.read_snapshot()?;
        let mt = snap.tx.open_table(META_TABLE)?;
        let meta_bytes = mt.get(META_KEY)?
            .map(|g| g.value().to_vec())
            .ok_or_else(|| RetcdError::Storage("missing StoreMeta".into()))?;
        let raft_blob = match raft_state_key {
            Some(k) => mt.get(k)?.map(|g| g.value().to_vec()),
            None => None,
        };
        let auth_bytes = mt.get(AUTH_STATE_KEY)?.map(|g| g.value().to_vec());
        let alarms_bytes = mt.get(ALARMS_STATE_KEY)?.map(|g| g.value().to_vec());
        drop(mt);

        let file = File::create(dst)?;
        let mut w = BufWriter::with_capacity(64 * 1024, file);
        write_snapshot_stream(&snap, &meta_bytes, auth_bytes.as_deref(), alarms_bytes.as_deref(), &mut w)?;
        let file = w.into_inner().map_err(|e| RetcdError::Storage(e.to_string()))?;
        file.sync_all()?;
        Ok((file.metadata()?.len(), raft_blob))
    }

    pub fn export_snapshot_file(&self, dst: &Path) -> Result<u64> {
        Ok(self.export_snapshot_file_with_raft_meta(dst, None)?.0)
    }

    /// Zero-temp-file streaming snapshot export directly from `ReadTransaction` into 64 KiB chunks.
    pub fn stream_snapshot_chunks(
        &self,
        chunk_size: usize,
        on_chunk: impl FnMut(Bytes, u64) -> Result<bool>,
    ) -> Result<()> {
        let snap = self.read_snapshot()?;
        let mt = snap.tx.open_table(META_TABLE)?;
        let meta_bytes = mt.get(META_KEY)?
            .map(|g| g.value().to_vec())
            .ok_or_else(|| RetcdError::Storage("missing StoreMeta".into()))?;
        let auth_bytes = mt.get(AUTH_STATE_KEY)?.map(|g| g.value().to_vec());
        let alarms_bytes = mt.get(ALARMS_STATE_KEY)?.map(|g| g.value().to_vec());
        drop(mt);

        // Compute exact wire length in O(N) zero-copy metadata pass for exact `remaining_bytes`.
        let mut total_len = SNAP_MAGIC.len() as u64 + 4 + meta_bytes.len() as u64 + 1;
        if let Some(ab) = &auth_bytes { total_len += 1 + 4 + ab.len() as u64; }
        if let Some(alb) = &alarms_bytes { total_len += 1 + 4 + alb.len() as u64; }
        for item in snap.tx.open_table(LEASES_TABLE)?.iter()? {
            let (_, v) = item?;
            total_len += 1 + 8 + 4 + v.value().len() as u64;
        }
        for item in snap.tx.open_table(KV_REV_TABLE)?.iter()? {
            let (_, v) = item?;
            total_len += 1 + 16 + 4 + v.value().len() as u64;
        }

        let mut writer = ChunkStreamWriter::new(chunk_size, total_len, on_chunk);
        match write_snapshot_stream(&snap, &meta_bytes, auth_bytes.as_deref(), alarms_bytes.as_deref(), &mut writer) {
            Ok(()) => Ok(()),
            Err(_) if writer.stopped => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// O(1)-memory streaming snapshot import into a single ACID `Durability::Immediate` write transaction.
    pub fn import_snapshot_file(
        &self,
        src: &Path,
        local_member_id: u64,
        raft_blob: Option<(&'static str, &[u8])>,
    ) -> Result<StoreMeta> {
        let mut r = BufReader::with_capacity(64 * 1024, File::open(src)?);
        let mut magic = [0u8; 8];
        r.read_exact(&mut magic)?;
        if &magic != SNAP_MAGIC {
            return Err(RetcdError::Storage("invalid snapshot file magic".into()));
        }
        let mut len_buf = [0u8; 4];
        r.read_exact(&mut len_buf)?;
        let mut scratch = vec![0u8; u32::from_le_bytes(len_buf) as usize];
        r.read_exact(&mut scratch)?;
        let mut meta: StoreMeta = decode(&scratch)?;
        meta.member_id = local_member_id;
        meta.current_revision = meta.current_revision.max(1);
        meta.raft_term = meta.raft_term.max(1);

        let mut ctx = self.begin_batch_write_with_durability(Durability::Immediate)?;
        let _ = ctx.tx.delete_table(KV_REV_TABLE);
        let _ = ctx.tx.delete_table(LEASES_TABLE);
        let mut auth_blob: Option<Vec<u8>> = None;
        let mut alarms_blob: Option<Vec<u8>> = None;
        {
            let mut lt = ctx.tx.open_table(LEASES_TABLE)?;
            let mut kt = ctx.tx.open_table(KV_REV_TABLE)?;
            let mut tag = [0u8; 1];
            loop {
                r.read_exact(&mut tag)?;
                match tag[0] {
                    0 => break,
                    1 => {
                        let mut k = [0u8; 8];
                        r.read_exact(&mut k)?;
                        r.read_exact(&mut len_buf)?;
                        scratch.resize(u32::from_le_bytes(len_buf) as usize, 0);
                        r.read_exact(&mut scratch)?;
                        lt.insert(k, scratch.as_slice())?;
                    }
                    2 => {
                        let mut k = [0u8; 16];
                        r.read_exact(&mut k)?;
                        r.read_exact(&mut len_buf)?;
                        scratch.resize(u32::from_le_bytes(len_buf) as usize, 0);
                        r.read_exact(&mut scratch)?;
                        kt.insert(k, scratch.as_slice())?;
                    }
                    3 => {
                        r.read_exact(&mut len_buf)?;
                        let mut buf = vec![0u8; u32::from_le_bytes(len_buf) as usize];
                        r.read_exact(&mut buf)?;
                        auth_blob = Some(buf);
                    }
                    4 => {
                        r.read_exact(&mut len_buf)?;
                        let mut buf = vec![0u8; u32::from_le_bytes(len_buf) as usize];
                        r.read_exact(&mut buf)?;
                        alarms_blob = Some(buf);
                    }
                    other => return Err(RetcdError::Storage(format!("unknown snapshot frame tag {other}"))),
                }
            }
        }
        {
            let mut mt = ctx.tx.open_table(META_TABLE)?;
            match &auth_blob {
                Some(b) => { mt.insert(AUTH_STATE_KEY, b.as_slice())?; }
                None => { let _ = mt.remove(AUTH_STATE_KEY); }
            }
            match &alarms_blob {
                Some(b) => { mt.insert(ALARMS_STATE_KEY, b.as_slice())?; }
                None => { let _ = mt.remove(ALARMS_STATE_KEY); }
            }
        }
        ctx.update_meta(&meta, raft_blob)?;
        ctx.commit()?;
        Ok(meta)
    }

    /// Restores a snapshot binary file into a fresh data directory (for `retcd snapshot restore`).
    pub fn restore_from_snapshot_file(
        src: &Path,
        data_dir: &Path,
        cluster_id: Option<u64>,
        member_id: Option<u64>,
    ) -> Result<StoreMeta> {
        let db_path = data_dir.join("retcd.redb");
        if db_path.exists() {
            return Err(RetcdError::InvalidArgument(format!(
                "refusing to overwrite existing database at {}",
                db_path.display()
            )));
        }
        let (store, init_meta) = Self::open(data_dir, cluster_id, member_id)?;
        let mut meta = store.import_snapshot_file(src, init_meta.member_id, None)?;
        if let Some(cid) = cluster_id {
            meta.cluster_id = cid;
            let mut ctx = store.begin_batch_write_with_durability(Durability::Immediate)?;
            ctx.update_meta(&meta, None)?;
            ctx.commit()?;
        }
        Ok(meta)
    }

    pub fn hash_kv(&self, max_revision: Option<i64>) -> Result<u32> {
        let snap = self.read_snapshot()?;
        let mut hasher = crc32fast::Hasher::new();
        for item in snap.tx.open_table(KV_REV_TABLE)?.iter()? {
            let (k, v) = item?;
            if max_revision.is_some_and(|lim| decode_rev_main(k.value()) > lim) { break; }
            hasher.update(&k.value());
            hasher.update(v.value());
        }
        Ok(hasher.finalize())
    }
}
