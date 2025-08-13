// (주의) 샘플 크레이트명이 rustedb였다면 아래를 rustedb::* 로 바꾸세요.
use rustdb::*; 

fn main() -> std::io::Result<()> {
    // 엔진 데이터 디렉터리 경로 준비
    let dir = std::path::PathBuf::from("./.rustedb-demo");
    // 기존 테스트 디렉터리/로그를 지워서 "깨끗한 상태"로 시작
    // _ = ... 은 에러(폴더 없음 등)를 무시한다는 의미
    let _ = std::fs::remove_dir_all(&dir);

    // 스토리지 엔진 오픈(디렉터리 생성 → WAL 파일 열기 → 복구 실행)
    // Engine::open(&dir)은 내부에서 WAL을 스캔해 커밋된 것만 REDO 적용
    let mut eng = Engine::open(&dir)?;

    // ───────────── Tx1: put key1=value1 ─────────────
    let mut tx1 = eng.begin()?; // 트랜잭션 시작 (tx.id, tx.start_ts 발급 + WAL Begin 기록)
    // key1에 value1 쓰기 (WAL에 Put 기록, write-set에 임시 반영)
    eng.write_put(&mut tx1, b"key1".to_vec(), b"value1".to_vec())?;
    // 커밋 (WAL Commit + fsync → 커밋 TS로 MVCCStore에 실제 버전 반영)
    eng.commit(&mut tx1)?;
    println!("Committed tx1");

    // ───────────── Tx2: read snapshot ─────────────
    // 읽기만 하므로 가변이 필요 없어 immut으로 OK
    let tx2 = eng.begin()?; // 새로운 스냅샷 TS로 시작(이 순간의 버전 시점 고정)
    // read는 먼저 자기 write-set을 보고, 없으면 MVCCStore의 '보이는 버전'을 찾는다
    let v = eng.read(&tx2, b"key1").unwrap();
    println!("Tx2 reads key1 = {}", String::from_utf8_lossy(&v));

    // ───────────── Tx3: delete then rollback ─────────────
    let mut tx3 = eng.begin()?;                   // 새 트랜잭션 시작
    eng.write_delete(&mut tx3, b"key1".to_vec())?; // 삭제 의도(WAL Delete + write-set 톰스톤)
    eng.rollback(&mut tx3)?;                      // 롤백(현재 구현: write-set만 폐기)
    println!("Rolled back tx3");

    // ───────────── Tx4: update and commit ─────────────
    let mut tx4 = eng.begin()?;                    // 새 트랜잭션 시작
    eng.write_put(&mut tx4, b"key1".to_vec(), b"value2".to_vec())?; // value2로 업데이트
    eng.commit(&mut tx4)?;                         // 커밋 → key1의 새 버전 begin=커밋TS로 기록
    println!("Committed tx4");

    // ───────────── 재시작 시나리오(복구) ─────────────
    // 새로운 엔진 인스턴스를 같은 디렉터리로 오픈
    // → WAL을 처음부터 읽어 'Commit이 있는 트랜잭션'만 재적용(REDO-only)
    let mut eng2 = Engine::open(&dir)?;
    let tx5 = eng2.begin()?; // 복구 후 스냅샷으로 읽기
    let v2 = eng2.read(&tx5, b"key1").unwrap();
    println!("After recovery, key1 = {}", String::from_utf8_lossy(&v2));

    Ok(())
}
