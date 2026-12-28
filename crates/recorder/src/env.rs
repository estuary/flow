//! A RocksDB Env which notifies a Recorder of each file operation. The C++ half
//! is `env.cpp`, which calls the `recorder_*` functions defined here.
//!
//! Each returns null on success, or else an error message which the caller
//! frees. A panic must not unwind into C++, so it becomes a fault.

use crate::Recorder;
use std::ffi::c_char;
use std::sync::Arc;

unsafe extern "C" {
    /// Build an Env which owns `recorder`, an `Arc<Recorder>` made raw. It's
    /// given to `recorder_release` when the Env is destroyed.
    fn recorder_new_env(recorder: *const std::ffi::c_void) -> *mut librocksdb_sys::rocksdb_env_t;
}

impl Recorder {
    /// Build a RocksDB Env which records the files of a database opened with it.
    /// The Env and its databases share ownership of the Recorder.
    pub fn new_env(self: &Arc<Self>) -> rocksdb::Env {
        // Safety: `recorder_new_env` returns a valid `rocksdb_env_t`,
        // which the `rocksdb::Env` then owns.
        unsafe { rocksdb::Env::from_raw(recorder_new_env(Arc::into_raw(self.clone()).cast())) }
    }
}

/// Call `op` with the recorder, and map its outcome to a C++ caller's.
///
/// Safety: `recorder` must be that of a live Env.
unsafe fn call(
    recorder: *const Recorder,
    op: impl FnOnce(&Recorder) -> anyhow::Result<()>,
) -> *mut c_char {
    let recorder = unsafe { &*recorder };

    // A Recorder which panics is faulted, and its state isn't used again.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| op(recorder)))
        .unwrap_or_else(|_| {
            let err = anyhow::anyhow!("recorder panicked");
            recorder.fault(&err);
            Err(err)
        });

    match result {
        Ok(()) => std::ptr::null_mut(),
        Err(err) => {
            let message = format!("{err:#}").replace('\0', "");
            let message = std::ffi::CString::new(message).expect("NULs were removed");
            // Safety: `message` is NUL-terminated. `strdup` allocates with the
            // `malloc` which the caller's `free` pairs with.
            unsafe { libc::strdup(message.as_ptr()) }
        }
    }
}

/// Safety: `data` must be valid for reads of `len` bytes.
unsafe fn path<'a>(data: *const u8, len: usize) -> anyhow::Result<&'a str> {
    Ok(std::str::from_utf8(unsafe { bytes(data, len) })?)
}

/// Safety: `data` must be valid for reads of `len` bytes, unless `len` is zero.
unsafe fn bytes<'a>(data: *const u8, len: usize) -> &'a [u8] {
    if len == 0 {
        return &[]; // `data` may be null.
    }
    unsafe { std::slice::from_raw_parts(data, len) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_release(recorder: *const Recorder) {
    drop(unsafe { Arc::from_raw(recorder) });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_create(
    recorder: *const Recorder,
    name: *const u8,
    name_len: usize,
    fnode: *mut i64,
) -> *mut c_char {
    unsafe {
        call(recorder, |recorder| {
            *fnode = recorder.create(path(name, name_len)?)?;
            Ok(())
        })
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_write(
    recorder: *const Recorder,
    fnode: i64,
    offset: u64,
    data: *const u8,
    data_len: usize,
) -> *mut c_char {
    unsafe {
        call(recorder, |recorder| {
            recorder.write(fnode, offset as i64, bytes(data, data_len))
        })
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_link(
    recorder: *const Recorder,
    src: *const u8,
    src_len: usize,
    target: *const u8,
    target_len: usize,
) -> *mut c_char {
    unsafe {
        call(recorder, |recorder| {
            recorder.link(path(src, src_len)?, path(target, target_len)?)
        })
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_rename(
    recorder: *const Recorder,
    src: *const u8,
    src_len: usize,
    target: *const u8,
    target_len: usize,
) -> *mut c_char {
    unsafe {
        call(recorder, |recorder| {
            recorder.rename(path(src, src_len)?, path(target, target_len)?)
        })
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_remove(
    recorder: *const Recorder,
    name: *const u8,
    name_len: usize,
) -> *mut c_char {
    unsafe { call(recorder, |recorder| recorder.remove(path(name, name_len)?)) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn recorder_sync(recorder: *const Recorder) -> *mut c_char {
    unsafe { call(recorder, |recorder| recorder.sync()) }
}

#[cfg(test)]
mod test {
    /// A panic while recording must fault the Recorder, and not unwind.
    #[tokio::test]
    async fn a_panic_is_a_fault() {
        let recorder = crate::recorder::test::unreachable_recorder();

        for op in [
            (|_| panic!("a bug")) as fn(&crate::Recorder) -> anyhow::Result<()>,
            |recorder| recorder.sync(),
        ] {
            let message = unsafe { super::call(&recorder, op) };
            assert!(!message.is_null());
            unsafe { libc::free(message.cast()) };
        }
    }
}
