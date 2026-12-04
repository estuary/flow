//! Duties of sandbox-init as PID 1 of its sandbox.
//!
//! Commands run as sandbox-init's own user, so the kernel's protections of a
//! PID namespace's init are what keep commands from killing it. The kernel
//! drops signals to init which it has no handler for, from within its
//! namespace, so sandbox-init installs no handler of SIGTERM, SIGINT, or SIGHUP.
//!
//! Orphaned processes are re-parented to PID 1, which must reap them.

use anyhow::Context;

/// Prepare this process to run as its sandbox's init.
///
/// It becomes non-dumpable, so that commands can't ptrace it or read its
/// memory. When it's PID 1, it reaps orphaned processes from here on.
///
/// Must be called within a Tokio runtime.
pub fn become_init() -> anyhow::Result<()> {
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)
        .context("failed to make sandbox-init non-dumpable")?;

    if rustix::process::getpid().is_init() {
        tokio::spawn(reap_orphans());
    } else {
        tracing::warn!("sandbox-init is not PID 1, and commands may be able to signal it");
    }
    Ok(())
}

// Pids of children spawned by `spawn` and owned by a `Child`, which reaps them.
static TRACKED: std::sync::Mutex<std::collections::BTreeSet<libc::pid_t>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// A child process of `spawn`. It's an `async_process::Child`, which reaps it.
pub struct Child {
    inner: std::mem::ManuallyDrop<async_process::Child>,
}

impl std::ops::Deref for Child {
    type Target = async_process::Child;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl std::ops::DerefMut for Child {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        let pid = self.inner.id() as libc::pid_t;
        // Drop first, as it may signal `pid`, which must not yet be reaped.
        unsafe { std::mem::ManuallyDrop::drop(&mut self.inner) };
        TRACKED.lock().unwrap().remove(&pid);
    }
}

/// Spawn `cmd`. `reap_orphans` leaves it to its `Child`, whose wait would
/// otherwise race the reaper's.
pub fn spawn(cmd: &mut std::process::Command) -> std::io::Result<Child> {
    let mut tracked = TRACKED.lock().unwrap();

    let child = cmd.spawn()?;
    tracked.insert(child.id() as libc::pid_t);

    Ok(Child {
        inner: std::mem::ManuallyDrop::new(child.into()),
    })
}

async fn reap_orphans() {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        interval.tick().await;
        reap_exited_orphans();
    }
}

// Reap exited children which `spawn` didn't spawn.
//
// `waitid` with WNOWAIT reports an exited child without reaping it. A tracked
// child is left to its `Child`, which reaps it promptly, and other exited
// children are reaped at the next interval.
fn reap_exited_orphans() {
    let tracked = TRACKED.lock().unwrap();

    loop {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let flags = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;

        // Fails with ECHILD if there are no children.
        if unsafe { libc::waitid(libc::P_ALL, 0, &mut info, flags) } != 0 {
            return;
        }
        // Zero if no child has exited.
        let pid = unsafe { info.si_pid() };
        if pid == 0 || tracked.contains(&pid) {
            return;
        }
        unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
        tracing::debug!(pid, "reaped an orphaned process");
    }
}
