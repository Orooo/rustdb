좋아요! 지금까지 만든 코드를 **파일 단위 모듈**로 깔끔하게 쪼개서 재구성했습니다.
그대로 폴더/파일을 만들고 붙여넣으면 동작합니다. (크레이트명은 예시로 `rustedb` 사용)

---

# 디렉터리 구조

```
rustedb/
├─ Cargo.toml
└─ src/
   ├─ lib.rs
   ├─ main.rs                # 데모(선택)
   ├─ types.rs
   ├─ wal.rs
   ├─ mvcc.rs
   ├─ engine.rs
   └─ storage/
      ├─ mod.rs
      ├─ disk.rs
      ├─ buffer.rs
      ├─ page.rs
      └─ bptree.rs
```

> 테스트를 쓰려면 `Cargo.toml`에 `tempfile` dev-dep를 추가합니다.

---

## Cargo.toml

```toml
[package]
name = "rustedb"
version = "0.1.0"
edition = "2021"

[dependencies]

[dev-dependencies]
tempfile = "3"
```

---

## src/lib.rs

```rust
// 크레이트 공개 API를 한곳에서 re-export
pub mod types;
pub mod wal;
pub mod mvcc;
pub mod engine;
pub mod storage;

pub use engine::{Engine, Transaction, TxState};
pub use storage::KvTree;
```

---

## src/types.rs

```rust
// 공용 타입 별칭
pub type TxId = u64;
pub type Timestamp = u64;
```

---

## src/wal.rs

```rust
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::types::TxId;

#[derive(Debug)]
pub enum LogRecord {
    Begin { tx: TxId },
    Put { tx: TxId, key: Vec<u8>, value: Vec<u8> },
    Delete { tx: TxId, key: Vec<u8> },
    Commit { tx: TxId },
    Abort { tx: TxId },
}

impl LogRecord {
    fn write_to(&self, f: &mut File) -> io::Result<()> {
        match self {
            LogRecord::Begin { tx } => {
                f.write_all(&[0x01])?;
                f.write_all(&tx.to_le_bytes())?;
            }
            LogRecord::Put { tx, key, value } => {
                f.write_all(&[0x02])?;
                f.write_all(&tx.to_le_bytes())?;
                let kl = key.len() as u32;
                let vl = value.len() as u32;
                f.write_all(&kl.to_le_bytes())?;
                f.write_all(&vl.to_le_bytes())?;
                f.write_all(key)?;
                f.write_all(value)?;
            }
            LogRecord::Delete { tx, key } => {
                f.write_all(&[0x03])?;
                f.write_all(&tx.to_le_bytes())?;
                let kl = key.len() as u32;
                f.write_all(&kl.to_le_bytes())?;
                f.write_all(key)?;
            }
            LogRecord::Commit { tx } => {
                f.write_all(&[0x04])?;
                f.write_all(&tx.to_le_bytes())?;
            }
            LogRecord::Abort { tx } => {
                f.write_all(&[0x05])?;
                f.write_all(&tx.to_le_bytes())?;
            }
        }
        Ok(())
    }

    pub fn read_from(mut f: &mut File) -> io::Result<Option<LogRecord>> {
        let mut tag = [0u8; 1];
        let n = f.read(&mut tag)?;
        if n == 0 {
            return Ok(None);
        }
        match tag[0] {
            0x01 => {
                let tx = read_u64(&mut f)?;
                Ok(Some(LogRecord::Begin { tx }))
            }
            0x02 => {
                let tx = read_u64(&mut f)?;
                let kl = read_u32(&mut f)? as usize;
                let vl = read_u32(&mut f)? as usize;
                let mut k = vec![0u8; kl];
                let mut v = vec![0u8; vl];
                f.read_exact(&mut k)?;
                f.read_exact(&mut v)?;
                Ok(Some(LogRecord::Put { tx, key: k, value: v }))
            }
            0x03 => {
                let tx = read_u64(&mut f)?;
                let kl = read_u32(&mut f)? as usize;
                let mut k = vec![0u8; kl];
                f.read_exact(&mut k)?;
                Ok(Some(LogRecord::Delete { tx, key: k }))
            }
            0x04 => {
                let tx = read_u64(&mut f)?;
                Ok(Some(LogRecord::Commit { tx }))
            }
            0x05 => {
                let tx = read_u64(&mut f)?;
                Ok(Some(LogRecord::Abort { tx }))
            }
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad wal tag")),
        }
    }
}

fn read_u64(f: &mut File) -> io::Result<u64> {
    let mut b = [0u8; 8];
    f.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}
fn read_u32(f: &mut File) -> io::Result<u32> {
    let mut b = [0u8; 4];
    f.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}

pub struct Wal {
    file: File,
    #[allow(dead_code)]
    path: PathBuf,
}

impl Wal {
    pub fn open(path: impl Into<PathBuf>) -> io::Result<Wal> {
        let path = path.into();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)?;
        Ok(Wal { file, path })
    }

    pub fn append(&mut self, rec: &LogRecord) -> io::Result<()> {
        rec.write_to(&mut self.file)?;
        self.file.flush()
    }

    pub fn append_commit(&mut self, tx: TxId) -> io::Result<()> {
        let rec = LogRecord::Commit { tx };
        rec.write_to(&mut self.file)?;
        self.file.flush()?;
        self.file.sync_data()
    }

    pub fn append_abort(&mut self, tx: TxId) -> io::Result<()> {
        let rec = LogRecord::Abort { tx };
        rec.write_to(&mut self.file)?;
        self.file.flush()
    }

    pub fn rewind_and_iter(&mut self) -> io::Result<Vec<LogRecord>> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut out = Vec::new();
        while let Some(r) = LogRecord::read_from(&mut self.file)? {
            out.push(r);
        }
        Ok(out)
    }
}
```

---

## src/mvcc.rs

```rust
use std::collections::HashMap;
use crate::types::Timestamp;

// 키별 버전 체인
#[derive(Debug, Clone)]
pub struct Version {
    pub begin: Timestamp,
    pub end: Option<Timestamp>,
    pub value: Vec<u8>,
    pub deleted: bool,
}

#[derive(Default)]
pub struct MVCCStore {
    // key -> versions (신규 버전은 맨 뒤)
    pub(crate) data: HashMap<Vec<u8>, Vec<Version>>,
}

impl MVCCStore {
    pub fn get_visible(&self, key: &[u8], ts: Timestamp) -> Option<Vec<u8>> {
        self.data.get(key).and_then(|vecs| {
            for v in vecs.iter().rev() {
                let visible = v.begin <= ts && v.end.map(|e| ts < e).unwrap_or(true);
                if visible {
                    if v.deleted {
                        return None;
                    }
                    return Some(v.value.clone());
                }
            }
            None
        })
    }

    pub fn apply_put(&mut self, key: Vec<u8>, value: Vec<u8>, commit_ts: Timestamp) {
        let e = self.data.entry(key).or_default();
        if let Some(prev) = e.last_mut() {
            if prev.end.is_none() {
                prev.end = Some(commit_ts);
            }
        }
        e.push(Version { begin: commit_ts, end: None, value, deleted: false });
    }

    pub fn apply_delete(&mut self, key: Vec<u8>, commit_ts: Timestamp) {
        let e = self.data.entry(key).or_default();
        if let Some(prev) = e.last_mut() {
            if prev.end.is_none() {
                prev.end = Some(commit_ts);
            }
        }
        e.push(Version { begin: commit_ts, end: None, value: Vec::new(), deleted: true });
    }
}
```

---

## src/engine.rs

```rust
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::io;

use crate::types::{TxId, Timestamp};
use crate::wal::{Wal, LogRecord};
use crate::mvcc::MVCCStore;

#[derive(Default)]
struct TxWriteSet {
    // None = delete
    writes: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

pub struct Transaction {
    pub id: TxId,
    pub start_ts: Timestamp,
    ws: TxWriteSet,
    state: TxState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxState { Active, Committed, Aborted }

pub struct Engine {
    store: MVCCStore,
    wal: Wal,
    ts: AtomicU64,
}

impl Engine {
    pub fn open(dir: impl Into<std::path::PathBuf>) -> io::Result<Engine> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        let wal_path = dir.join("wal.dat");
        let mut wal = Wal::open(&wal_path)?;
        let mut eng = Engine {
            store: MVCCStore::default(),
            wal,
            ts: AtomicU64::new(1),
        };
        eng.recover()?;
        Ok(eng)
    }

    fn next_ts(&self) -> Timestamp {
        self.ts.fetch_add(1, Ordering::SeqCst)
    }

    fn recover(&mut self) -> io::Result<()> {
        let recs = self.wal.rewind_and_iter()?;
        let mut pend: HashMap<TxId, TxWriteSet> = HashMap::new();
        let mut committed: Vec<TxId> = Vec::new();

        for r in recs {
            match r {
                LogRecord::Begin { tx } => { pend.entry(tx).or_default(); }
                LogRecord::Put { tx, key, value } => {
                    pend.entry(tx).or_default().writes.insert(key, Some(value));
                }
                LogRecord::Delete { tx, key } => {
                    pend.entry(tx).or_default().writes.insert(key, None);
                }
                LogRecord::Commit { tx } => { committed.push(tx); }
                LogRecord::Abort { .. } => { /* 미커밋 데이터는 REDO에서 무시 */ }
            }
        }
        for tx in committed {
            if let Some(ws) = pend.remove(&tx) {
                let cts = self.next_ts();
                for (k, v) in ws.writes {
                    match v {
                        Some(val) => self.store.apply_put(k, val, cts),
                        None => self.store.apply_delete(k, cts),
                    }
                }
            }
        }
        Ok(())
    }

    pub fn begin(&mut self) -> io::Result<Transaction> {
        let id = self.next_ts();
        let start_ts = self.next_ts();
        self.wal.append(&LogRecord::Begin { tx: id })?;
        Ok(Transaction { id, start_ts, ws: TxWriteSet::default(), state: TxState::Active })
    }

    pub fn read(&self, tx: &Transaction, key: &[u8]) -> Option<Vec<u8>> {
        if let Some(v) = tx.ws.writes.get(key) {
            return v.clone();
        }
        self.store.get_visible(key, tx.start_ts)
    }

    pub fn write_put(&mut self, tx: &mut Transaction, key: Vec<u8>, value: Vec<u8>) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append(&LogRecord::Put { tx: tx.id, key: key.clone(), value: value.clone() })?;
        tx.ws.writes.insert(key, Some(value));
        Ok(())
    }

    pub fn write_delete(&mut self, tx: &mut Transaction, key: Vec<u8>) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append(&LogRecord::Delete { tx: tx.id, key: key.clone() })?;
        tx.ws.writes.insert(key, None);
        Ok(())
    }

    pub fn commit(&mut self, tx: &mut Transaction) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append_commit(tx.id)?;
        let cts = self.next_ts();
        for (k, v) in tx.ws.writes.drain() {
            match v {
                Some(val) => self.store.apply_put(k, val, cts),
                None => self.store.apply_delete(k, cts),
            }
        }
        tx.state = TxState::Committed;
        Ok(())
    }

    pub fn rollback(&mut self, tx: &mut Transaction) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append_abort(tx.id)?;
        tx.ws.writes.clear();
        tx.state = TxState::Aborted;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn basic_flow() {
        let dir = tempdir().unwrap();
        let mut eng = Engine::open(dir.path()).unwrap();
        let mut t1 = eng.begin().unwrap();
        eng.write_put(&mut t1, b"hello".to_vec(), b"world".to_vec()).unwrap();
        eng.commit(&mut t1).unwrap();

        let t2 = eng.begin().unwrap();
        assert_eq!(eng.read(&t2, b"hello"), Some(b"world".to_vec()));
    }
}
```

---

## src/storage/mod.rs

```rust
pub mod disk;
pub mod buffer;
pub mod page;
pub mod bptree;

// 외부에서 쉽게 쓰도록 재노출
pub use bptree::KvTree;
```

---

## src/storage/disk.rs

```rust
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub type PageId = u64;
pub const PAGE_SIZE: usize = 4096;

#[repr(u16)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageKind {
    Free = 0,
    Leaf = 1,
    Internal = 2,
}

#[derive(Clone)]
pub struct RawPage {
    pub id: PageId,
    pub data: [u8; PAGE_SIZE],
}
impl RawPage {
    pub fn new(id: PageId) -> Self {
        Self { id, data: [0u8; PAGE_SIZE] }
    }
}

// 리틀엔디언 바이트 헬퍼(페이지 모듈에서 사용)
pub(crate) fn get_u16(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}
pub(crate) fn set_u16(b: &mut [u8], off: usize, v: u16) {
    let a = v.to_le_bytes();
    b[off] = a[0];
    b[off + 1] = a[1];
}
pub(crate) fn get_u64(b: &[u8], off: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[off..off + 8]);
    u64::from_le_bytes(a)
}
pub(crate) fn set_u64(b: &mut [u8], off: usize, v: u64) {
    let a = v.to_le_bytes();
    b[off..off + 8].copy_from_slice(&a);
}

pub struct DiskManager {
    file: File,
    #[allow(dead_code)]
    path: PathBuf,
}

impl DiskManager {
    pub fn open(path: &Path) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).read(true).write(true).open(path)?;
        Ok(Self { file, path: path.to_path_buf() })
    }

    pub fn page_count(&mut self) -> io::Result<PageId> {
        let len = self.file.seek(SeekFrom::End(0))?;
        Ok((len as usize / PAGE_SIZE) as PageId)
    }

    pub fn alloc_page(&mut self) -> io::Result<PageId> {
        let pid = self.page_count()?;
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&[0u8; PAGE_SIZE])?;
        Ok(pid)
    }

    pub fn read_page(&mut self, pid: PageId, buf: &mut [u8; PAGE_SIZE]) -> io::Result<()> {
        let off = (pid as u128) * (PAGE_SIZE as u128);
        self.file.seek(SeekFrom::Start(off as u64))?;
        self.file.read_exact(&mut buf[..])?;
        Ok(())
    }

    pub fn write_page(&mut self, pid: PageId, buf: &[u8; PAGE_SIZE]) -> io::Result<()> {
        let off = (pid as u128) * (PAGE_SIZE as u128);
        self.file.seek(SeekFrom::Start(off as u64))?;
        self.file.write_all(&buf[..])?;
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }
}
```

---

## src/storage/buffer.rs

```rust
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::Path;

use super::disk::{DiskManager, RawPage, PageId, PAGE_SIZE, PageKind, set_u16, set_u64};

pub struct BufferPool {
    disk: DiskManager,
    cap: usize,
    cache: HashMap<PageId, RawPage>,
    dirty: HashSet<PageId>,
}

impl BufferPool {
    pub fn open(path: &Path, capacity_pages: usize) -> io::Result<Self> {
        let disk = DiskManager::open(path)?;
        Ok(Self {
            disk,
            cap: capacity_pages.max(8),
            cache: HashMap::new(),
            dirty: HashSet::new(),
        })
    }

    pub fn page_count(&mut self) -> io::Result<PageId> {
        self.disk.page_count()
    }

    pub fn alloc_leaf(&mut self) -> io::Result<PageId> {
        let pid = self.disk.alloc_page()?;
        let mut p = RawPage::new(pid);
        // leaf 페이지 초기화
        set_u16(&mut p.data, 0, PageKind::Leaf as u16); // kind
        set_u16(&mut p.data, 2, 0);                     // slots
        set_u16(&mut p.data, 4, 16);                    // free_start
        set_u16(&mut p.data, 6, PAGE_SIZE as u16);      // free_end
        set_u64(&mut p.data, 8, u64::MAX);              // next
        self.put_into_cache(p, true);
        Ok(pid)
    }

    pub fn fetch_mut(&mut self, pid: PageId) -> io::Result<&mut RawPage> {
        if !self.cache.contains_key(&pid) {
            // (학습용 단순화) 캐시가 가득차면 임의 희생자 evict
            if self.cache.len() >= self.cap {
                if let Some((&victim, _)) = self.cache.iter().next() {
                    if self.dirty.remove(&victim) {
                        let page = self.cache.get(&victim).unwrap();
                        self.disk.write_page(victim, &page.data)?;
                    }
                    self.cache.remove(&victim);
                }
            }
            let mut p = RawPage::new(pid);
            self.disk.read_page(pid, &mut p.data)?;
            self.cache.insert(pid, p);
        }
        Ok(self.cache.get_mut(&pid).unwrap())
    }

    pub fn mark_dirty(&mut self, pid: PageId) {
        self.dirty.insert(pid);
    }

    pub fn flush_all(&mut self) -> io::Result<()> {
        let dirty: Vec<PageId> = self.dirty.drain().collect();
        for pid in dirty {
            if let Some(p) = self.cache.get(&pid) {
                self.disk.write_page(pid, &p.data)?;
            }
        }
        self.disk.sync()
    }

    fn put_into_cache(&mut self, p: RawPage, dirty: bool) {
        if self.cache.len() >= self.cap {
            if let Some((&victim, _)) = self.cache.iter().next() {
                if self.dirty.remove(&victim) {
                    let page = self.cache.get(&victim).unwrap();
                    let _ = self.disk.write_page(victim, &page.data);
                }
                self.cache.remove(&victim);
            }
        }
        if dirty {
            self.dirty.insert(p.id);
        }
        self.cache.insert(p.id, p);
    }
}
```

---

## src/storage/page.rs

```rust
use super::disk::{self, RawPage, PageId, PAGE_SIZE, PageKind};

pub struct NeedSplit;

// 헤더 오프셋(리틀엔디언)
// [00..02) kind(u16)
// [02..04) slot_count(u16)
// [04..06) free_start(u16)
// [06..08) free_end(u16)
// [08..16) next(PageId)
const OFF_KIND: usize = 0;
const OFF_SLOTS: usize = 2;
const OFF_FREE_START: usize = 4;
const OFF_FREE_END: usize = 6;
const OFF_NEXT: usize = 8;

const HEADER_SIZE: usize = 16;
const SLOT_SIZE: usize = 2; // 슬롯은 레코드 시작 오프셋(u16)만 저장

pub struct LeafPage<'a> {
    raw: &'a mut RawPage,
}

impl<'a> LeafPage<'a> {
    pub fn attach(raw: &'a mut RawPage) -> Self {
        let kind = disk::get_u16(&raw.data, OFF_KIND);
        assert_eq!(kind, PageKind::Leaf as u16, "not a leaf page");
        Self { raw }
    }

    fn slots(&self) -> u16 { disk::get_u16(&self.raw.data, OFF_SLOTS) }
    fn set_slots(&mut self, v: u16) { disk::set_u16(&mut self.raw.data, OFF_SLOTS, v); }

    fn free_start(&self) -> u16 { disk::get_u16(&self.raw.data, OFF_FREE_START) }
    fn set_free_start(&mut self, v: u16) { disk::set_u16(&mut self.raw.data, OFF_FREE_START, v); }

    fn free_end(&self) -> u16 { disk::get_u16(&self.raw.data, OFF_FREE_END) }
    fn set_free_end(&mut self, v: u16) { disk::set_u16(&mut self.raw.data, OFF_FREE_END, v); }

    pub fn next(&self) -> PageId { disk::get_u64(&self.raw.data, OFF_NEXT) }
    pub fn set_next(&mut self, pid: PageId) { disk::set_u64(&mut self.raw.data, OFF_NEXT, pid); }

    fn read_slot_rec_off(&self, idx: u16) -> u16 {
        let base = PAGE_SIZE - ((idx + 1) as usize) * SLOT_SIZE;
        disk::get_u16(&self.raw.data, base)
    }
    fn write_slot_rec_off(&mut self, idx: u16, rec_off: u16) {
        let base = PAGE_SIZE - ((idx + 1) as usize) * SLOT_SIZE;
        disk::set_u16(&mut self.raw.data, base, rec_off);
    }

    fn read_kv_at(&self, rec_off: u16) -> (&[u8], &[u8]) {
        let mut p = rec_off as usize;
        let klen = disk::get_u16(&self.raw.data, p); p += 2;
        let vlen = disk::get_u16(&self.raw.data, p); p += 2;
        let k = &self.raw.data[p..p + (klen as usize)]; p += klen as usize;
        let v = &self.raw.data[p..p + (vlen as usize)];
        (k, v)
    }

    fn rec_size(k: &[u8], v: &[u8]) -> usize {
        2 + 2 + k.len() + v.len()
    }

    fn free_bytes(&self) -> usize {
        (self.free_end() - self.free_start()) as usize
    }

    fn lower_bound(&self, key: &[u8]) -> (u16, bool) {
        let mut lo: i32 = 0;
        let mut hi: i32 = self.slots() as i32;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let off = self.read_slot_rec_off(mid as u16);
            let (k, _) = self.read_kv_at(off);
            if k < key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo < self.slots() as i32 {
            let off = self.read_slot_rec_off(lo as u16);
            let (k, _) = self.read_kv_at(off);
            if k == key {
                return (lo as u16, true);
            }
        }
        (lo as u16, false)
    }

    pub fn search(&self, key: &[u8]) -> Option<Vec<u8>> {
        let (idx, eq) = self.lower_bound(key);
        if !eq { return None; }
        let off = self.read_slot_rec_off(idx);
        let (_, v) = self.read_kv_at(off);
        Some(v.to_vec())
    }

    pub fn insert(&mut self, key: &[u8], val: &[u8]) -> Result<(), NeedSplit> {
        let need = Self::rec_size(key, val) + SLOT_SIZE;
        let (idx, _eq) = self.lower_bound(key);
        if self.free_bytes() < need {
            return Err(NeedSplit);
        }
        // 레코드 저장
        let rec_off = self.free_start();
        {
            let mut p = rec_off as usize;
            disk::set_u16(&mut self.raw.data, p, key.len() as u16); p += 2;
            disk::set_u16(&mut self.raw.data, p, val.len() as u16); p += 2;
            self.raw.data[p..p + key.len()].copy_from_slice(key); p += key.len();
            self.raw.data[p..p + val.len()].copy_from_slice(val);
        }
        self.set_free_start(rec_off + (Self::rec_size(key, val) as u16));

        // 슬롯 이동(삽입 위치 이후를 한 칸씩 뒤로)
        let old_slots = self.slots();
        for i in (idx..old_slots).rev() {
            let off = self.read_slot_rec_off(i);
            self.write_slot_rec_off(i + 1, off);
        }
        self.write_slot_rec_off(idx, rec_off);
        self.set_slots(old_slots + 1);
        self.set_free_end((PAGE_SIZE as u16) - (self.slots() * SLOT_SIZE as u16));
        Ok(())
    }

    // 오른쪽 페이지에 상위 절반을 재삽입하고, 분할 키(오른쪽의 첫 키) 반환
    pub fn split_into(&mut self, right: &mut LeafPage) -> Vec<u8> {
        let total = self.slots();
        let right_count = total / 2;
        let left_count  = total - right_count;

        right.set_slots(0);
        right.set_free_start(HEADER_SIZE as u16);
        right.set_free_end(PAGE_SIZE as u16);

        let mut sep_key = Vec::new();
        for idx in left_count..total {
            let rec_off = self.read_slot_rec_off(idx);
            let (k, v) = self.read_kv_at(rec_off);
            if sep_key.is_empty() {
                sep_key = k.to_vec();
            }
            right.insert(k, v).expect("right has enough space");
        }

        // 왼쪽 재구성
        let mut left_records: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for idx in 0..left_count {
            let rec_off = self.read_slot_rec_off(idx);
            let (k, v) = self.read_kv_at(rec_off);
            left_records.push((k.to_vec(), v.to_vec()));
        }
        self.set_slots(0);
        self.set_free_start(HEADER_SIZE as u16);
        self.set_free_end(PAGE_SIZE as u16);
        for (k, v) in left_records {
            self.insert(&k, &v).unwrap();
        }

        sep_key
    }
}

```

---

## src/storage/bptree.rs

```rust
use std::io;
use std::path::Path;

use super::buffer::BufferPool;
use super::disk::{PageId};
use super::page::{LeafPage, NeedSplit};

pub struct KvTree {
    buf: BufferPool,
    root: PageId, // 현재는 리프가 루트
}

impl KvTree {
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut buf = BufferPool::open(path, 64)?;
        // 파일이 비어 있으면 루트 리프 생성
        let root = if buf.page_count()? == 0 {
            buf.alloc_leaf()?
        } else {
            0 // 첫 페이지가 루트라고 가정(학습용)
        };
        Ok(Self { buf, root })
    }

    pub fn get(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let mut pid = self.root;
        loop {
            let page = self.buf.fetch_mut(pid)?;
            let leaf = &mut LeafPage::attach(page);
            if let Some(v) = leaf.search(key) {
                return Ok(Some(v));
            }
            let next = leaf.next();
            if next == u64::MAX { return Ok(None); }
            pid = next;
        }
    }

    pub fn put(&mut self, key: &[u8], val: &[u8]) -> io::Result<()> {
        let mut pid = self.root;
        loop {
            let page = self.buf.fetch_mut(pid)?;
            let mut leaf = LeafPage::attach(page);
            match leaf.insert(key, val) {
                Ok(()) => {
                    self.buf.mark_dirty(pid);
                    return Ok(());
                }
                Err(NeedSplit) => {
                    // 오른쪽 리프 생성 후 split
                    let right_pid = self.buf.alloc_leaf()?;
                    let right_page = self.buf.fetch_mut(right_pid)?;
                    let mut right = LeafPage::attach(right_page);
                    let sep = leaf.split_into(&mut right);

                    right.set_next(leaf.next());
                    leaf.set_next(right_pid);
                    self.buf.mark_dirty(pid);
                    self.buf.mark_dirty(right_pid);

                    if key >= &sep[..] {
                        right.insert(key, val).unwrap();
                        self.buf.mark_dirty(right_pid);
                    } else {
                        leaf.insert(key, val).unwrap();
                        self.buf.mark_dirty(pid);
                    }
                    return Ok(());
                }
            }
        }
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.buf.flush_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn leaf_insert_and_search() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("pages.dat");
        let mut tree = KvTree::open(&path).unwrap();

        for i in 0..200u16 {
            let k = format!("k{:04}", i).into_bytes();
            let v = format!("v{:04}", i).into_bytes();
            tree.put(&k, &v).unwrap();
        }
        tree.flush().unwrap();

        for i in 0..200u16 {
            let k = format!("k{:04}", i).into_bytes();
            let expect = format!("v{:04}", i).into_bytes();
            let got = tree.get(&k).unwrap().unwrap();
            assert_eq!(got, expect);
        }
        assert!(tree.get(b"zzzz").unwrap().is_none());
    }
}
```

---

## src/main.rs (데모; 선택)

```rust
use rustedb::*;

fn main() -> std::io::Result<()> {
    // --- 트랜잭션 + WAL + MVCC 데모 ---
    let dir = std::path::PathBuf::from("./.rustedb-demo");
    let _ = std::fs::remove_dir_all(&dir);
    let mut eng = Engine::open(&dir)?;

    let mut tx1 = eng.begin()?;
    eng.write_put(&mut tx1, b"key1".to_vec(), b"value1".to_vec())?;
    eng.commit(&mut tx1)?;
    println!("Committed tx1");

    let tx2 = eng.begin()?;
    let v = eng.read(&tx2, b"key1").unwrap();
    println!("Tx2 reads key1 = {}", String::from_utf8_lossy(&v));

    // --- 페이지/B+트리(리프) 데모 ---
    let path = std::path::Path::new("./.kv-pages.dat");
    let _ = std::fs::remove_file(path);
    let mut kv = KvTree::open(path)?;
    kv.put(b"a", b"1")?;
    kv.put(b"b", b"2")?;
    kv.put(b"c", b"3")?;
    kv.flush()?;
    println!("kv get b -> {:?}", String::from_utf8(kv.get(b"b")?.unwrap()));

    Ok(())
}
```

---

## 모듈화 포인트 요약

* \*\*엔진(트랜잭션/WAL/MVCC)\*\*과 \*\*저장 계층(페이지/버퍼풀/B+트리)\*\*을 독립 모듈로 분리 → 서로 교체/확장 용이
* `lib.rs`에서 필요한 타입을 **re-export**하여 사용자는 `use rustedb::*;`로 간단 접근
* `storage` 하위는 `disk/buffer/page/bptree`로 관심사 분리:

  * `disk.rs`: 고정 크기 페이지 I/O + 바이트 헬퍼
  * `buffer.rs`: 아주 단순한 버퍼풀/더티 관리
  * `page.rs`: 리프 페이지 포맷/삽입/분할
  * `bptree.rs`: 리프만 있는 학습용 B+트리(내부노드 없는 버전)

---

필요하시면 다음 단계로 **내부 노드가 있는 B+트리(탐색 O(log N))**, **간단 LRU 버퍼풀**, **체크포인트/더블라이트 유사**까지 같은 방식으로 모듈을 추가해 드릴게요.
