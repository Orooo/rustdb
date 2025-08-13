use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

pub type TxId = u64;        // 트랜잭션 식별자(논리 ID)
pub type Timestamp = u64;   // 단순 증가 타임스탬프(스냅샷/커밋 버전 용)

// 한 키의 '버전' 레코드: MVCC 가시성 판단에 사용
#[derive(Debug, Clone)]
struct Version {
    begin: Timestamp,           // 이 버전이 유효해지는 시점
    end: Option<Timestamp>,     // 이 버전이 종료되는 시점(None이면 최신)
    value: Vec<u8>,             // 값(바이너리)
    deleted: bool,              // 삭제 마커(TOMBSTONE)
}

// 메모리 내 MVCC 저장소: key -> time-ordered versions
#[derive(Default)]
struct MVCCStore {
    // key -> versions (newest at the end)
    data: HashMap<Vec<u8>, Vec<Version>>,
}

impl MVCCStore {
    // 주어진 스냅샷 ts에서 보이는 값 선택
    fn get_visible(&self, key: &[u8], ts: Timestamp) -> Option<Vec<u8>> {
        self.data.get(key).and_then(|vecs| {
            // 최신 버전부터 역순으로 스캔해 최초로 '가시'한 버전 반환
            for v in vecs.iter().rev() {
                let visible = v.begin <= ts && v.end.map(|e| ts < e).unwrap_or(true);
                if visible {
                    if v.deleted { return None; }     // 삭제 버전이면 None
                    return Some(v.value.clone());
                }
            }
            None
        })
    }

    // 커밋 시점에 실제 버전(put) 반영
    fn apply_put(&mut self, key: Vec<u8>, value: Vec<u8>, commit_ts: Timestamp) {
        let e = self.data.entry(key).or_default();
        // 직전 최신 버전의 end를 커밋 시점으로 닫음
        if let Some(prev) = e.last_mut() {
            if prev.end.is_none() {
                prev.end = Some(commit_ts);
            }
        }
        // 새 버전 오픈
        e.push(Version{ begin: commit_ts, end: None, value, deleted: false });
    }

    // 커밋 시점에 삭제 버전 반영
    fn apply_delete(&mut self, key: Vec<u8>, commit_ts: Timestamp) {
        let e = self.data.entry(key).or_default();
        if let Some(prev) = e.last_mut() {
            if prev.end.is_none() { prev.end = Some(commit_ts); }
        }
        e.push(Version { begin: commit_ts, end: None, value: Vec::new(), deleted: true });
    }
}

// WAL 레코드: 아주 단순한 바이너리 포맷
#[derive(Debug)]
enum LogRecord {
    Begin{ tx: TxId },
    Put{ tx: TxId, key: Vec<u8>, value: Vec<u8> },
    Delete{ tx: TxId, key: Vec<u8> },
    Commit{ tx: TxId },
    Abort{ tx: TxId },
}

impl LogRecord {
    // 레코드를 파일에 직렬화해서 기록
    fn write_to(&self, f: &mut File) -> io::Result<()> {
        match self {
            LogRecord::Begin{ tx } => {
                f.write_all(&[0x01])?;
                f.write_all(&tx.to_le_bytes())?;
            }
            LogRecord::Put{tx, key, value} => {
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

    // 파일에서 레코드를 역직렬화(EOF면 None)
    fn read_from(mut f: &mut File) -> io::Result<Option<LogRecord>> {
        let mut tag = [0u8;1];
        let n = f.read(&mut tag)?;
        if n == 0 { return Ok(None); } // EOF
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
                Ok(Some(LogRecord::Put{ tx, key: k, value: v }))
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
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad tag")),
        }
    }
}

// u64/u32 헬퍼(LE)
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

// WAL 파일 핸들러
struct Wal {
    file: File,
    path: PathBuf, // 현재 코드는 안 쓰지만(미사용 필드), 로테이션/압축 등 확장 시 유용
}

impl Wal {
    // 파일 열기(append 모드)
    fn open(path: impl Into<PathBuf>) -> io::Result<Wal> {
        let path = path.into();
        let file = OpenOptions::new().create(true).read(true).append(true).open(&path)?;
        Ok(Wal { file, path })
    }

    // 일반 레코드 추가(플러시까지)
    fn append(&mut self, rec: &LogRecord) -> io::Result<()> {
        rec.write_to(&mut self.file)?;
        self.file.flush()
    }

    // 커밋 레코드 추가 + fsync로 내구성 보장
    fn append_commit(&mut self, tx:TxId) -> io::Result<()> {
        let rec = LogRecord::Commit { tx };
        rec.write_to(&mut self.file)?;
        self.file.flush()?;
        self.file.sync_data() // 커밋 시점에 디스크 동기화
    }

    // 파일 처음부터 끝까지 스캔하여 레코드 벡터로 반환
    fn rewind_and_iter(&mut self) -> io::Result<Vec<LogRecord>> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut out = Vec::new();
        while let Some(r) = LogRecord::read_from(&mut self.file)? {
            out.push(r);
        }
        Ok(out)
    }
}

// 트랜잭션의 임시 변경 모음(쓰기 세트)
// None == delete(톰스톤)
#[derive(Default)]
struct TxWriteSet {
    writes: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

// 트랜잭션 핸들
pub struct Transaction {
    pub id: TxId,             // 트랜잭션 ID
    pub start_ts: Timestamp,  // 스냅샷 기준 시각
    ws: TxWriteSet,           // 아직 커밋되지 않은 로컬 변경
    state: TxState,           // 상태
}

// 상태 열거형 (오타 주의: Commited -> Committed 권장)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxState { Active, Commited, Aborted }

// 간단 엔진: MVCC 저장소 + WAL + TS 생성기
pub struct Engine {
    store: MVCCStore,
    wal: Wal,
    ts: AtomicU64,
}

impl Engine {
    // 디렉터리 생성 후 WAL 열고, REDO 복구 실행
    pub fn open(dir: impl Into<PathBuf>) -> io::Result<Engine> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        let wal_path = dir.join("wal.dat");
        let wal = Wal::open(&wal_path)?; // 지역 바인딩은 불변이어도 OK (아래에서 구조체로 move)
        let mut eng = Engine {
            store: MVCCStore::default(),
            wal,
            ts: AtomicU64::new(1), // 증가형 TS 시퀀스
        };
        eng.recover()?; // &mut self로 내부 wal을 가변 참조하여 사용
        Ok(eng)
    }

    // 단조 증가 TS 발급
    fn next_ts(&self) -> Timestamp {
        self.ts.fetch_add(1, Ordering::SeqCst)    
    }

    // REDO 복구: Commit이 찍힌 트랜잭션만 반영 (Begin/Put/Delete 수집 -> Commit 본 것만 적용)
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
                LogRecord::Abort { tx: _ } => { /* 현재 구현은 REDO에서 무시(참고: Abort를 기록하면 로테이션시 유리) */ }
            }
        }
        // 커밋된 트랜잭션만 커밋 타임스탬프를 새로 발급해 반영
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

    // 트랜잭션 시작: ID/스냅샷 TS 발급 + WAL에 Begin 기록
    pub fn begin(&mut self) -> io::Result<Transaction> {
        let id = self.next_ts();
        let start_ts = self.next_ts();
        self.wal.append(&LogRecord::Begin { tx: id })?;
        Ok(Transaction { id, start_ts, ws: TxWriteSet::default(), state: TxState::Active })
    }

    // 읽기: 자신의 write set을 우선(자기 쓰기 읽기), 없으면 MVCC 스냅샷에서 조회
    pub fn read(&self, tx: &Transaction, key: &[u8]) -> Option<Vec<u8>> {
        if let Some(v) = tx.ws.writes.get(key) {
            return v.clone();
        }
        self.store.get_visible(key, tx.start_ts)
    }

    // 쓰기(put): WAL에 Put 기록하고 write set에 적재(아직 실제 반영 X)
    pub fn write_put(&mut self, tx: &mut Transaction, key: Vec<u8>, value: Vec<u8>) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append(&LogRecord::Put { tx: tx.id, key: key.clone(), value: value.clone() })?;
        tx.ws.writes.insert(key, Some(value));
        Ok(())
    }

    // 삭제: WAL에 Delete 기록하고 write set에 톰스톤
    pub fn write_delete(&mut self, tx: &mut Transaction, key: Vec<u8>) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append(&LogRecord::Delete { tx: tx.id, key: key.clone() })?;
        tx.ws.writes.insert(key, None);
        Ok(())
    }

    // 커밋: 1) WAL에 Commit + fsync 2) 커밋 TS로 MVCC 반영 3) 상태 전이
    pub fn commit(&mut self, tx: &mut Transaction) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        self.wal.append_commit(tx.id)?; // 내구성 보장
        let cts = self.next_ts();       // 커밋 버전
        for (k, v) in tx.ws.writes.drain() {
            match v {
                Some(val) => self.store.apply_put(k, val, cts),
                None => self.store.apply_delete(k, cts),
            }
        }
        tx.state = TxState::Commited;   // (오타 주의: Committed 권장)
        Ok(())
    }

    // 롤백: 현재 구현은 Abort를 WAL에 남기지 않고 메모리 write set만 폐기
    // (복구 관점에선 'Commit 없음 == 미커밋'이므로 REDO에서 무시됨)
    pub fn rollback(&mut self, tx: &mut Transaction) -> io::Result<()> {
        if tx.state != TxState::Active { return Err(io::Error::new(io::ErrorKind::Other, "tx not active")); }
        tx.ws.writes.clear();
        tx.state = TxState::Aborted;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_flow() {
        let tmpdir = tempfile::tempdir().unwrap();
        let dir = tmpdir.path();
        let mut eng = Engine::open(dir).unwrap();
        let mut t1 = eng.begin().unwrap();
        eng.write_put(&mut t1, b"hello".to_vec(), b"world!".to_vec()).unwrap();
        eng.commit(&mut t1).unwrap();

        let mut t2 = eng.begin().unwrap();
        assert_eq!(eng.read(&t2, b"hello"), Some(b"world!".to_vec()));
        eng.write_delete(&mut t2, b"hello".to_vec()).unwrap();
        eng.rollback(&mut t2).unwrap();
        assert_eq!(eng.read(&t2, b"hello"), Some(b"world!".to_vec()));
    }
}
