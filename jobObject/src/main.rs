use std::{ffi::c_void, mem::size_of, thread, time::Duration};

use windows::Win32::Foundation::{CloseHandle, HANDLE};
use windows::Win32::System::Threading::GetCurrentProcess;
use windows::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, SetInformationJobObject,
    JOBOBJECT_CPU_RATE_CONTROL_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    // 정보 클래스는 아래 상수(값)들을 그대로 사용합니다.
    JobObjectCpuRateControlInformation, JobObjectExtendedLimitInformation,
    // 플래그들
    JOB_OBJECT_CPU_RATE_CONTROL_ENABLE, JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOB_OBJECT_LIMIT_PROCESS_MEMORY,
};

fn main() -> windows::core::Result<()> {
    unsafe {
        // 1) Job 생성
        let h_job: HANDLE = CreateJobObjectW(None, None)?;
        assert!(!h_job.is_invalid());

        // 2) 메모리 제한 + Job 닫히면 하위 프로세스 종료
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        // 일부 버전에선 .0이 필요할 수 있습니다(래퍼 타입일 때).
        limits.BasicLimitInformation.LimitFlags =
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_PROCESS_MEMORY;
        limits.ProcessMemoryLimit = (300usize * 1024 * 1024) as usize; // 300MB

        // SetInformationJobObject는 Result<()> 반환 → ? 로 에러 전파
        SetInformationJobObject(
            h_job,
            JobObjectExtendedLimitInformation,
            &limits as *const _ as *const c_void,
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )?;

        // 3) CPU 하드캡 20% (2000 = 20% * 100)
        let mut cpu = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION::default();
        cpu.ControlFlags = JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;

        // union 필드(CpuRate) 설정은 unsafe 필요
        // crate 버전에 따라 접근 방식이 다를 수 있습니다.
        // 가장 호환성 좋은 직접 대입:
        cpu.Anonymous.CpuRate = 2000;

        SetInformationJobObject(
            h_job,
            JobObjectCpuRateControlInformation,
            &cpu as *const _ as *const c_void,
            size_of::<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION>() as u32,
        )?;

        // 4) 현재 프로세스를 Job에 소속
        let current = GetCurrentProcess();
        AssignProcessToJobObject(h_job, current)?;

        println!("Job에 현재 프로세스를 넣고 CPU=20%, Mem=300MB 제한을 설정했습니다.");

        // 5) 부하 걸어보기
        let mut data = Vec::<u8>::with_capacity(200 * 1024 * 1024);
        data.resize(data.capacity(), 1);

        let start = std::time::Instant::now();
        let mut cnt = 0u64;
        while start.elapsed() < Duration::from_secs(15) {
            cnt = cnt.wrapping_add(1);
            if cnt % 10_000_000 == 0 {
                thread::yield_now();
            }
        }

        println!("busy work done: cnt={}", cnt);

        // 6) 핸들 닫기(반환값 무시)
        let _ = CloseHandle(h_job);
    }
    Ok(())
}
