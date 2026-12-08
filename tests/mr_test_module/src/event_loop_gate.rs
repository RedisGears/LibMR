//! Test-only gate: hold queued LibMR work until a caller has disconnected.
use mr::redis_module::{Context, RedisError, RedisResult, RedisString, RedisValue};
use std::ffi::c_void;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

// 0: idle, 1: queued, 2: paused, 3: timed out.
static STATE: AtomicU8 = AtomicU8::new(0);

extern "C" {
    fn MR_EventLoopAddTask(callback: unsafe extern "C" fn(*mut c_void), ctx: *mut c_void);
}

unsafe extern "C" fn wait_for_resume(_ctx: *mut c_void) {
    if STATE
        .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }
    // A failed test must not leave the event loop blocked indefinitely.
    let deadline = Instant::now() + Duration::from_secs(30);
    while STATE.load(Ordering::SeqCst) == 2 {
        if Instant::now() >= deadline {
            let _ = STATE.compare_exchange(2, 3, Ordering::SeqCst, Ordering::SeqCst);
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

pub fn pause(_ctx: &Context, _args: Vec<RedisString>) -> RedisResult {
    STATE
        .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
        .map_err(|_| RedisError::Str("event loop gate is already active"))?;
    unsafe { MR_EventLoopAddTask(wait_for_resume, std::ptr::null_mut()) };
    Ok(RedisValue::SimpleStringStatic("OK"))
}

pub fn state(_ctx: &Context, _args: Vec<RedisString>) -> RedisResult {
    Ok(RedisValue::Integer(STATE.load(Ordering::SeqCst) as i64))
}

pub fn resume(_ctx: &Context, _args: Vec<RedisString>) -> RedisResult {
    if STATE.swap(0, Ordering::SeqCst) == 3 {
        return Err(RedisError::Str("event loop gate timed out"));
    }
    Ok(RedisValue::SimpleStringStatic("OK"))
}
