// WAL 레코드: 아주 단순한 바이너리 포맷
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::types::TxId;

#[derive(Debug)]
pub enum LogRecord {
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