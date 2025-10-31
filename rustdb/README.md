# rustdb (InnoDB-ish)

학습용 초미니 스토리지 엔진:
- MVCC (버전 체인) 기반 스냅샷 읽기
- WAL(Write-Ahead Log) + 커밋 시 fsync
- 트랜잭션 begin/read/put/delte/commit/rollback

## 실행
```bash
cargo run
```