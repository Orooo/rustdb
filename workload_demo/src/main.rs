use std::{
    env,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use crossbeam_channel::{unbounded, Receiver, Sender};

#[derive(Clone, Copy)]
enum Job {
    Cpu(u32),       // 소수 계산 상한 (CPU 바운드)
    Io(Duration),   // 대기 시간 (I/O 바운드)
}

fn prime_count(limit: u32) -> usize {
    let mut count = 0usize;
    'outer: for n in 2..=limit {
        let max = (n as f64).sqrt() as u32;
        for d in 2..=max {
            if n % d == 0 {
                continue 'outer;
            }
        }
        count += 1;
    }
    count
}

#[cfg(target_os = "windows")]
fn set_process_priority(class: &str) {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, SetPriorityClass, ABOVE_NORMAL_PRIORITY_CLASS,
        BELOW_NORMAL_PRIORITY_CLASS, HIGH_PRIORITY_CLASS, IDLE_PRIORITY_CLASS,
        NORMAL_PRIORITY_CLASS, REALTIME_PRIORITY_CLASS,
    };

    let value = match class.to_lowercase().as_str() {
        "idle" => IDLE_PRIORITY_CLASS,
        "below" | "belownormal" => BELOW_NORMAL_PRIORITY_CLASS,
        "normal" => NORMAL_PRIORITY_CLASS,
        "abovenormal" | "above" => ABOVE_NORMAL_PRIORITY_CLASS, // ← 오타 수정
        "high" => HIGH_PRIORITY_CLASS,
        "realtime" => REALTIME_PRIORITY_CLASS,
        _ => {
            eprintln!("[warn] 알 수 없는 priority: {class}. 지원: idle|below|normal|above|high|realtime");
            return;
        }
    };

    unsafe {
        if SetPriorityClass(GetCurrentProcess(), value) == 0 {
            eprintln!("[warn] SetPriorityClass 실패(권한 또는 정책 문제일 수 있음)");
        } else {
            println!("[info] 프로세스 우선순위 적용: {class}");
        }
    }
}

#[cfg(not(target_os = "windows"))]
fn set_process_priority(_class: &str) {
    println!("[info] 이 플랫폼에서는 priority 변경을 건너뜁니다.");
}

fn parse_args() -> (usize, usize, u32, u32, Option<String>) {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let mut workers = workers;
    let mut jobs: usize = 200;
    let mut io_percent: u32 = 30;   // 0~100
    let mut cpu_limit: u32 = 30_000;    // prime_count 상한
    let mut priority: Option<String> = None;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--workers" | "-w" => {
                if let Some(v) = args.next() {
                    workers = v.parse().unwrap_or(workers);
                }
            }
            "--jobs" | "-j" => {
                if let Some(v) = args.next() {
                    jobs = v.parse().unwrap_or(jobs);
                }
            }
            "--io" => {
                if let Some(v) = args.next() {
                    io_percent = v.parse().unwrap_or(io_percent).min(100);
                }
            }
            "--cpu" => {
                if let Some(v) = args.next() {
                    cpu_limit = v.parse().unwrap_or(cpu_limit);
                }
            }
            "--priority" | "-p" => {
                if let Some(v) = args.next() {
                    priority = Some(v);
                }
            }
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            _ => {
                eprintln!("알 수 없는 옵션: {arg}");
                print_help();
                std::process::exit(1);
            }
        }
    }
    (workers, jobs, io_percent, cpu_limit, priority)
}

fn print_help() {
    println!(
        "\
workload_demo - 간단한 작업 큐/워커 스레드 데모

사용법:
  cargo run --release -- [옵션]

옵션:
  -w, --workers <N>     워커 스레드 수(기본: 논리 코어 수)
  -j, --jobs <N>        생성할 전체 작업 수(기본: 200)
      --io <PCT>        I/O 작업 비율 % (0~100, 기본: 30)
      --cpu <N>         CPU 작업 난이도 (소수 계산 상한, 기본: 30000)
  -p, --priority <LV>   (Windows) 프로세스 우선순위: idle|below|normal|above|high|realtime
  -h, --help            도움말
"
    );
}

fn main() {
    let (workers, jobs, io_percent, cpu_limit, priority) = parse_args();

    if let Some(p) = &priority {
        set_process_priority(p);
    }

    println!(
        "[config] workers={workers}, jobs={jobs}, io%={io_percent}, cpu_limit={cpu_limit}, priority={:?}",
        priority.as_deref().unwrap_or("default")
    );

    let (tx, rx): (Sender<Job>, Receiver<Job>) = unbounded();
    let stop = Arc::new(AtomicBool::new(false));
    let q_len = Arc::new(AtomicUsize::new(0));
    let done_total = Arc::new(AtomicUsize::new(0));
    let done_cpu = Arc::new(AtomicUsize::new(0));
    let done_io = Arc::new(AtomicUsize::new(0));

    // Ctrl+C로 조기 중단
    {
        let stop = stop.clone();
        ctrlc::set_handler(move || {
            eprintln!("\n[ctrlc] 중단 신호 수신. 프로듀서 종료 후 남은 작업 처리/종료합니다…");
            stop.store(true, Ordering::SeqCst);
            // 채널 닫기 용 drop(tx) 불필요: producer 종료 시 자동 드롭
        })
        .expect("ctrlc 핸들러 설정 실패");
    }

    // 리포터 스레드: 초당 처리량/큐 길이 출력
    {
        let q_len = q_len.clone();
        let done_total = done_total.clone();
        let stop_r = stop.clone();
        thread::spawn(move || {
            let mut last = 0usize;
            let start = Instant::now();
            loop {
                thread::sleep(Duration::from_secs(1));
                let now = done_total.load(Ordering::Relaxed);
                let delta = now.saturating_sub(last);
                last = now;
                let q = q_len.load(Ordering::Relaxed);
                let elapsed = start.elapsed().as_secs_f32();
                eprintln!(
                    "[stats] {:>6.2}s | done={} (+{}/s) | queue={}",
                    elapsed, now, delta, q
                );
                if q == 0 && stop_r.load(Ordering::Relaxed) {
                    break;
                }
            }
        });
    }

    // 워커 스레드들
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let rx = rx.clone();                 // crossbeam Receiver는 Clone 가능
        let q_len = q_len.clone();
        let done_total = done_total.clone();
        let done_cpu = done_cpu.clone();
        let done_io = done_io.clone();
        handles.push(thread::spawn(move || {
            while let Ok(job) = rx.recv() {  // 채널이 닫히면 Err로 종료
                match job {
                    Job::Cpu(limit) => {
                        let _ = prime_count(limit);
                        done_cpu.fetch_add(1, Ordering::Relaxed);
                    }
                    Job::Io(d) => {
                        thread::sleep(d);
                        done_io.fetch_add(1, Ordering::Relaxed);
                    }
                }
                q_len.fetch_sub(1, Ordering::SeqCst);
                done_total.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    // 프로듀서: 작업 생성
    let producer = {
        let stop = stop.clone();
        let tx = tx.clone();
        thread::spawn(move || {
            for id in 0..jobs {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                // 결정적 방식으로 IO 비율 유지
                let is_io = ((id % 100) as u32) < io_percent;
                let job = if is_io {
                    Job::Io(Duration::from_millis(50))
                } else {
                    Job::Cpu(cpu_limit)
                };
                if tx.send(job).is_err() {
                    break;
                }
                q_len.fetch_add(1, Ordering::SeqCst);
            }
            drop(tx);   // 작업 다 보냈다면 닫기
        })
    };

    // 프로듀서 스폰 직후, 메인 sender는 어 안 쓰므로 닫음.
    drop(tx);
    let _ = producer.join();
    for h in handles {
        let _ = h.join();
    }

    println!(
        "[done] total={} (cpu={}, io={})",
        done_total.load(Ordering::Relaxed),
        done_cpu.load(Ordering::Relaxed),
        done_io.load(Ordering::Relaxed)
    );
}
