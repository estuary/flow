//! The ordered sequence `run` executes, from its arguments to a running VM.
//!
//! `check` makes `run`'s read-only checks before anything is created. `run`
//! resolves paths, descriptors and image config into a `Machine`. `enter` issues
//! libkrun calls that tests can record without a VM.

use crate::image;
use crate::krun::{self, Krun};
use crate::landlock::{Access, Rule};
use crate::net;
use anyhow::Context;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, RawFd};
use std::path::Path;

/// The guest init, carried in the VMM's own image and injected into the guest
/// root as an overlay file. The leading slash is the guest path; the overlay
/// entry below has none, because overlay paths are entries in the root
/// virtiofs, which is how libkrun serves its own `/init.krun`.
pub const GUEST_INIT: &str = "/flow-connector-guest-init";
const GUEST_INIT_OVERLAY: &str = "flow-connector-guest-init";
const KRUN_CONFIG_OVERLAY: &str = ".krun_config.json";

/// Where the guest mounts the connector mount, whatever its host path: the
/// guest cannot make a host path's directories in a read-only root.
pub const GUEST_CONNECTOR_MOUNT: &str = "/connector-mount";

/// Mount points, as virtual directories in the root virtiofs. The scratch
/// disk's must match flow-connector-guest-init's `root::SCRATCH`.
const CONNECTOR_MOUNT_POINT: &str = "connector-mount";
const SCRATCH_MOUNT_POINT: &str = "scratch";

/// Mount points nested in the connector mount, as virtual directories in its
/// read-only virtiofs. The connector's scratch must match
/// flow-connector-guest-init's `root::CONNECTOR_SCRATCH`.
const CONNECTOR_SCRATCH_MOUNT_POINT: &str = "scratch";
pub const PERSISTENT_DISK_MOUNT_POINT: &str = "persist";

/// The connector image's private storage volume, mounted and served read-only.
const ROOTFS: &str = "/rootfs";
const SCRATCH_BACKING: &str = "/scratch-backing";
const PERSISTENT_DISK_SOURCE: &str = "/persistent-disk";
const SOCK: &str = "/sock";
const INIT_SOCK: &str = "/sock/init.sock";
const RESOLVER_SOCK: &str = "/sock/resolver.sock";

const CONNECTOR_MOUNT_TAG: &str = "connector-mount";
const PERSISTENT_DISK_TAG: &str = "persistent-disk";
const SCRATCH_ID: &str = "scratch";

const VSOCK_PORT: u32 = 49092;
const RESOLVER_VSOCK_PORT: u32 = 49093;

const KVM: &str = "/dev/kvm";
/// libkrun opens this itself, to attach `net::TAP`.
const TUN: &str = "/dev/net/tun";
/// `KVM_GET_API_VERSION`, `_IO(KVMIO, 0x00)`, and the one version KVM has.
const KVM_GET_API_VERSION: libc::Ioctl = 0xAE00;
const KVM_API_VERSION: libc::c_int = 12;

/// Where the scratch descriptor lands, so that everything above it can be
/// closed in one call and the name libkrun is given is a constant.
const SCRATCH_FD: RawFd = 3;

#[derive(clap::Args, Debug)]
pub struct Args {
    #[command(flatten)]
    pub policy: crate::policy::Args,

    /// The connector mount, at the absolute path it has on the host. Shared
    /// into the guest read-only at /connector-mount, which CONNECTOR_MOUNT in
    /// the workload's environment names.
    #[arg(long, value_name = "PATH", value_parser = guest_path)]
    pub connector_mount: String,

    /// Guest RAM. The caller sizes the container's own limit above it.
    #[arg(long, value_name = "N")]
    pub memory_mib: u32,

    #[arg(long, value_name = "N")]
    pub vcpus: u8,

    /// The size of the guest's scratch disk, which lives and dies with this VM.
    #[arg(long, value_name = "N")]
    pub disk_mib: u64,

    /// Declared TCP ports forwarded from the uplink into the guest.
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..))]
    pub ingress_port: Vec<u16>,

    /// Share the task's persistent disk into the guest at
    /// $CONNECTOR_MOUNT/persist.
    #[arg(long)]
    pub persistent_disk: bool,

    /// The IPv4 gateway the launcher granted for upstream DNS on UDP/53.
    #[arg(long, value_name = "IP", value_parser = crate::ingress::nameserver)]
    pub nameserver: std::net::Ipv4Addr,

    // The test controls below parse only with the `test-controls` feature.
    // Without it they keep their defaults, so the same code runs with them off.
    /// libkrun debug logging, VMM stage lines, the console tee and the
    /// resolver's per-query decision log.
    #[cfg_attr(feature = "test-controls", arg(long))]
    #[cfg_attr(not(feature = "test-controls"), arg(skip))]
    pub debug: bool,

    /// The upstream the resolver forwards to, in place of `--nameserver`.
    #[cfg_attr(feature = "test-controls", arg(long, value_name = "IP:PORT"))]
    #[cfg_attr(not(feature = "test-controls"), arg(skip))]
    pub resolver_upstream: Option<SocketAddr>,

    /// Replace the default workload argv. Takes every remaining argument, so
    /// it must come last.
    #[cfg_attr(
        feature = "test-controls",
        arg(long, value_name = "ARGV", num_args = 1.., allow_hyphen_values = true)
    )]
    #[cfg_attr(not(feature = "test-controls"), arg(skip))]
    pub exec: Option<Vec<String>>,
}

/// Everything `enter` needs, with nothing left to look up.
pub struct Machine {
    pub vcpus: u8,
    pub memory_mib: u32,
    pub debug: bool,
    pub connector_mount: String,
    pub persistent_disk: bool,
    pub overlays: Vec<Overlay>,
    pub scratch_path: String,
    pub console: Console,
}

pub struct Overlay {
    pub path: &'static str,
    /// `'static` because libkrun serves overlay files out of this memory for
    /// the VM's whole life and never copies it, so the mapping is leaked.
    pub data: &'static [u8],
    pub mode: u32,
}

pub struct Console {
    pub input: RawFd,
    pub output: RawFd,
    pub error: RawFd,
}

pub struct Checked {
    pub policy: crate::policy::Policy,
    pub inspect: image::InspectConfig,
}

/// `run`'s read-only prerequisites, checked before anything is created.
pub fn check(args: &Args) -> anyhow::Result<Checked> {
    check_read_only(&args.connector_mount)?;
    net::check_ipv6_disabled("default")?;
    let policy = crate::policy::check(&args.policy)?;
    let inspect =
        image::read_inspect(&Path::new(&args.connector_mount).join("image-inspect.json"))?;

    Ok(Checked { policy, inspect })
}

pub fn run(args: &Args) -> anyhow::Result<Infallible> {
    let Checked { policy, inspect } = check(args)?;
    check_kvm(KVM)?;

    // The first side-effecting step, so a missing or wrong library is the
    // first line on stderr with nothing half-built behind it.
    let krun = krun::Dynamic::load()?;
    stage(args.debug, "libkrun-loaded");

    // The guest's first packet has to meet a finished ruleset, so the whole
    // network is up before anything else happens.
    let vmm_subnets = net::vmm_subnets()?;
    let ruleset = crate::ruleset::render(&policy, &vmm_subnets, &args.ingress_port);
    net::create_tap()?;
    net::check_ipv6_disabled(net::TAP)?;
    net::apply_ruleset(&ruleset)?;
    stage(args.debug, "network-ready");

    let scratch = crate::disk::create(Path::new(SCRATCH_BACKING), args.disk_mib)?;
    stage(args.debug, "scratch-ready");

    let image = image::load(inspect, Path::new(ROOTFS))?;
    let guest_argv = image::guest_argv(&image::Guest {
        connector_mount: GUEST_CONNECTOR_MOUNT,
        persistent_disk: args.persistent_disk,
        exec: args.exec.as_deref(),
        uid: image.uid,
        gid: image.gid,
        groups: &image.groups,
        vsock_port: VSOCK_PORT,
        resolver_vsock_port: RESOLVER_VSOCK_PORT,
    });
    let krun_config = image::krun_config(
        &image,
        &guest_argv,
        &[("CONNECTOR_MOUNT", GUEST_CONNECTOR_MOUNT.to_string())],
    );

    let overlays = vec![
        Overlay {
            path: GUEST_INIT_OVERLAY,
            data: mmap(Path::new(GUEST_INIT))?,
            mode: 0o100755,
        },
        Overlay {
            path: KRUN_CONFIG_OVERLAY,
            data: Box::leak(krun_config.into_boxed_slice()),
            mode: 0o100644,
        },
    ];
    stage(args.debug, "image-config-ready");

    // Sweep before starting workers, which share this descriptor table.
    let scratch = sweep(scratch)?;
    stage(args.debug, "descriptors-swept");

    let console = Console {
        input: crate::console::input()?,
        output: crate::console::output(args.debug)?,
        error: libc::STDERR_FILENO,
    };

    let upstream = args
        .resolver_upstream
        .unwrap_or_else(|| SocketAddr::from((args.nameserver, 53)));
    // Returns once the resolver is listening, so a failure here is still a
    // pre-VM failure. After it, the resolver ends the process itself.
    crate::resolver::start(
        crate::resolver::Config::new(
            &policy,
            &vmm_subnets,
            SocketAddr::new(net::VMM_IP.into(), 53),
            upstream,
            args.debug,
        ),
        RESOLVER_SOCK,
    )?;
    stage(args.debug, "resolver-listening");

    // The socket libkrun binds inherits this, so `init.sock` is mode 0777 and
    // an unprivileged process can dial it. The `sock/` directory's mode is the
    // access control, and it belongs to the launcher.
    rustix::process::umask(rustix::fs::Mode::empty());

    let machine = Machine {
        vcpus: args.vcpus,
        memory_mib: args.memory_mib,
        debug: args.debug,
        connector_mount: args.connector_mount.clone(),
        persistent_disk: args.persistent_disk,
        overlays,
        scratch_path: crate::disk::proc_path(scratch),
        console,
    };
    stage(args.debug, "krun-start-enter");

    enter(&krun, &machine)
}

pub fn enter(krun: &dyn Krun, machine: &Machine) -> anyhow::Result<Infallible> {
    krun.init_log(libc::STDERR_FILENO, machine.debug)?;
    let ctx = krun.create_ctx()?;
    krun.set_vm_config(ctx, machine.vcpus, machine.memory_mib)?;

    // The container mounts also enforce read-only access (see `check_read_only`).
    krun.add_virtiofs3(ctx, krun::ROOT_TAG, ROOTFS, 0, true)?;
    krun.add_virtiofs3(ctx, CONNECTOR_MOUNT_TAG, &machine.connector_mount, 0, true)?;

    if machine.persistent_disk {
        // DAX maps host pages into the guest so the disk daemon's syncfs
        // includes shared mmap writes. The window is reused across files.
        const DAX_WINDOW: u64 = 512 << 20;
        krun.add_virtiofs3(
            ctx,
            PERSISTENT_DISK_TAG,
            PERSISTENT_DISK_SOURCE,
            DAX_WINDOW,
            false,
        )?;
    }
    // Each mount point follows its share: libkrun looks the share up by tag.
    let mut mount_points = vec![
        (krun::ROOT_TAG, SCRATCH_MOUNT_POINT),
        (krun::ROOT_TAG, CONNECTOR_MOUNT_POINT),
        (CONNECTOR_MOUNT_TAG, CONNECTOR_SCRATCH_MOUNT_POINT),
    ];
    if machine.persistent_disk {
        mount_points.push((CONNECTOR_MOUNT_TAG, PERSISTENT_DISK_MOUNT_POINT));
    }
    for (tag, path) in mount_points {
        krun.add_overlay_dir(ctx, tag, path, 0o040755)?;
    }
    for overlay in &machine.overlays {
        krun.add_overlay_file(ctx, overlay.path, overlay.data, overlay.mode)?;
    }
    krun.add_scratch_disk(ctx, SCRATCH_ID, &machine.scratch_path)?;
    krun.add_net_tap(ctx, net::TAP, &net::GUEST_MAC)?;

    // The explicit zero is load-bearing. The implicit vsock device enables TSI
    // INET hijacking, which would leave host-side socket proxies live even
    // with a tap in place.
    krun.disable_implicit_vsock(ctx)?;
    krun.add_vsock(ctx, 0)?;
    // libkrun listens, the guest connects, and neither side half-closes: a
    // shutdown of one direction would be read as end of stream by connector-init.
    krun.add_vsock_port2(ctx, VSOCK_PORT, INIT_SOCK, true)?;
    // The guest connects, and libkrun dials the resolver's refusals socket.
    krun.add_vsock_port2(ctx, RESOLVER_VSOCK_PORT, RESOLVER_SOCK, false)?;

    krun.disable_implicit_console(ctx)?;
    krun.add_console(
        ctx,
        machine.console.input,
        machine.console.output,
        machine.console.error,
    )?;

    // create_ctx must load libkrunfw before Landlock restricts file opens.
    krun.restrict_self(&landlock_rules(machine))?;
    krun.start_enter(ctx)
}

fn landlock_rules(machine: &Machine) -> Vec<Rule> {
    let rule = |path: &str, access| Rule {
        path: path.to_string(),
        access,
    };
    let mut rules = vec![
        rule(KVM, Access::ReadWriteFile),
        rule(TUN, Access::ReadWriteFile),
        rule(SCRATCH_BACKING, Access::ReadWriteFile),
        rule(SOCK, Access::BindSocket),
        rule(ROOTFS, Access::ReadTree),
        rule(&machine.connector_mount, Access::ReadTree),
    ];
    if machine.persistent_disk {
        rules.push(rule(PERSISTENT_DISK_SOURCE, Access::WriteTree));
    }
    rules
}

/// Move the scratch disk to a known descriptor and close everything above it.
///
/// The descriptors this process still owns afterwards are exactly stdio and
/// the scratch disk. The overlay mappings survive their files being closed,
/// nothing holds a tap descriptor - `ip` creates the device and libkrun opens
/// `/dev/net/tun` itself - and the resolver's sockets do not exist yet.
fn sweep(scratch: RawFd) -> anyhow::Result<RawFd> {
    if scratch != SCRATCH_FD {
        // SAFETY: both are descriptor numbers; dup2 closes whatever was at the
        // destination, and the source stays open until the range close below.
        if unsafe { libc::dup2(scratch, SCRATCH_FD) } < 0 {
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("moving the scratch disk to fd {SCRATCH_FD}"));
        }
    }
    // SAFETY: closes descriptors this process has no further use for.
    if unsafe { libc::close_range(SCRATCH_FD as libc::c_uint + 1, libc::c_uint::MAX, 0) } < 0 {
        return Err(std::io::Error::last_os_error()).context("closing inherited descriptors");
    }
    Ok(SCRATCH_FD)
}

fn read_only_mounts(connector_mount: &str) -> [(&str, &str); 3] {
    [
        ("/", "--read-only"),
        (
            ROOTFS,
            "--mount type=volume,source=V,destination=/rootfs,readonly",
        ),
        (
            connector_mount,
            "--mount type=bind,source=M,target=M,readonly",
        ),
    ]
}

/// Read-only container mounts protect connector-init, image inspection and
/// task-update credentials from guest writes, and bound rootfs storage use.
fn check_read_only(connector_mount: &str) -> anyhow::Result<()> {
    for (path, flag) in read_only_mounts(connector_mount) {
        let stat = rustix::fs::statvfs(path).with_context(|| format!("statvfs {path}"))?;

        if !stat.f_flag.contains(rustix::fs::StatVfsMountFlags::RDONLY) {
            anyhow::bail!("{}", writable_mount(path, flag));
        }
    }
    Ok(())
}

/// libkrun panics across its C boundary when it can't create a VM, with a
/// backtrace which says nothing of KVM. So a VMM without KVM says so, and
/// exits, before libkrun is called.
fn check_kvm(path: &str) -> anyhow::Result<()> {
    let kvm = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .with_context(|| format!("KVM is unavailable to this VMM: opening {path}"))?;
    // KVM refuses this ioctl with EINVAL unless its argument is zero, and an
    // omitted variadic argument is whatever its register holds.
    // SAFETY: an ioctl whose argument is a plain zero, on a descriptor open across it.
    let version = unsafe { libc::ioctl(kvm.as_raw_fd(), KVM_GET_API_VERSION, 0 as libc::c_ulong) };
    if version < 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("KVM is unavailable to this VMM: {path} is not KVM"));
    }
    if version != KVM_API_VERSION {
        anyhow::bail!(
            "KVM is unavailable to this VMM: {path} has API version {version}, not {KVM_API_VERSION}"
        );
    }
    Ok(())
}

fn writable_mount(path: &str, flag: &str) -> String {
    format!("{path} is writable; the VMM container must be launched with `{flag}`")
}

fn stage(debug: bool, name: &str) {
    if debug {
        eprint!("{}", crate::framed(&format!("stage={name}")));
    }
}

/// Leak the overlay mapping for libkrun; the backing file can close on return.
fn mmap(path: &Path) -> anyhow::Result<&'static [u8]> {
    let file = std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let len = file
        .metadata()
        .with_context(|| format!("sizing {}", path.display()))?
        .len() as usize;
    if len == 0 {
        anyhow::bail!("{} is empty", path.display());
    }

    // SAFETY: `len` is the file's size and the mapping is never unmapped.
    let address = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_PRIVATE,
            file.as_raw_fd(),
            0,
        )
    };
    if address == libc::MAP_FAILED {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("mmap {}", path.display()));
    }
    // SAFETY: mmap returned a readable mapping of `len` bytes that outlives
    // the process.
    Ok(unsafe { std::slice::from_raw_parts(address.cast::<u8>(), len) })
}

/// The connector mount is bound into this container at its host path, so a
/// relative path would name something else, and `/` is the VMM image.
fn guest_path(raw: &str) -> Result<String, String> {
    if !raw.starts_with('/') {
        return Err("expected an absolute path".to_string());
    }
    if raw.trim_end_matches('/').is_empty() {
        return Err("the guest root is not a mount point for this share".to_string());
    }
    Ok(raw.to_string())
}

#[cfg(test)]
mod tests {
    #[test]
    fn kvm_must_open_and_be_kvm() {
        let missing = super::check_kvm("/nonexistent/kvm").unwrap_err();
        assert_eq!(
            format!("{missing:#}"),
            "KVM is unavailable to this VMM: opening /nonexistent/kvm: \
             No such file or directory (os error 2)"
        );
        let other = super::check_kvm("/dev/null").unwrap_err();
        assert_eq!(
            format!("{other:#}"),
            "KVM is unavailable to this VMM: /dev/null is not KVM: \
             Inappropriate ioctl for device (os error 25)"
        );
    }

    use super::{Console, Machine, Overlay};
    use std::convert::Infallible;
    use std::os::fd::{AsRawFd, RawFd};
    use std::sync::Mutex;

    const CHILD_MARKER: &str = "CONNECTOR_VMM_DESCRIPTOR_CHILD";
    const CHILD_TEST: &str = "launch::tests::descriptor_ownership_child";
    const REPORT_BEGIN: &str = "-- descriptor report --";
    const REPORT_END: &str = "-- end --";

    #[test]
    fn libkrun_call_sequence() {
        let mut table = String::new();

        for (name, machine, refuse_landlock) in [
            ("base", base(), false),
            (
                "with a persistent disk",
                Machine {
                    persistent_disk: true,
                    ..base()
                },
                false,
            ),
            (
                "--debug",
                Machine {
                    debug: true,
                    console: Console {
                        input: 4,
                        // The tee's pipe, not stdout.
                        output: 6,
                        error: 2,
                    },
                    ..base()
                },
                false,
            ),
            ("a refused Landlock ruleset", base(), true),
        ] {
            let recorder = Recording {
                refuse_landlock,
                ..Default::default()
            };
            let error = super::enter(&recorder, &machine)
                .expect_err("the recording implementation never starts a VM");

            table.push_str(&format!("## {name}\n"));
            table.push_str(&recorder.calls());
            table.push_str(&format!("-> {error}\n\n"));
        }
        insta::assert_snapshot!(table);
    }

    #[test]
    fn the_read_only_mounts_the_launcher_owns() {
        let mut table = String::new();

        for (path, flag) in super::read_only_mounts("/tmp/connector-mounts-0/mount-acme") {
            table.push_str(&format!("{}\n", super::writable_mount(path, flag)));
        }
        for line in crate::framed(&table).lines() {
            assert!(
                !line.starts_with(' '),
                "framed a line beginning with a space: {line:?}"
            );
        }
        insta::assert_snapshot!(table);
    }

    /// Runs the real sweep in a child process and reports on it, because a
    /// sweep inside the test harness would close the harness's own
    /// descriptors.
    #[test]
    fn descriptor_ownership() {
        let output =
            std::process::Command::new(std::env::current_exe().expect("a test binary has a path"))
                .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
                .env(CHILD_MARKER, "1")
                .output()
                .expect("spawning the child");

        let stdout = String::from_utf8(output.stdout).expect("the child prints UTF-8");
        let stderr = String::from_utf8(output.stderr).expect("the child prints UTF-8");

        assert!(
            output.status.success(),
            "child failed: {:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            output.status,
        );
        assert!(
            stderr.contains("the child still reaches stderr"),
            "stderr was not usable after the sweep: {stderr:?}",
        );

        let report = stdout
            .split_once(REPORT_BEGIN)
            .and_then(|(_, rest)| rest.split_once(REPORT_END))
            .map(|(report, _)| report.trim().to_string())
            .unwrap_or_else(|| panic!("no report in the child's output:\n{stdout}"));

        insta::assert_snapshot!(report);
    }

    #[test]
    fn descriptor_ownership_child() {
        if std::env::var_os(CHILD_MARKER).is_none() {
            return;
        }
        let directory = tempfile::tempdir().expect("a temporary directory");

        // Opened first so it takes the lower number: the sweep must close it
        // even though the descriptor it keeps is opened afterwards.
        let unrelated = open(&directory.path().join("unrelated"), b"unrelated");
        let needed = open(&directory.path().join("needed"), b"needed");

        let scratch = super::sweep(needed.as_raw_fd()).expect("the sweep succeeds");
        let (unrelated, needed) = (unrelated.as_raw_fd(), needed.as_raw_fd());

        println!("{REPORT_BEGIN}");
        println!(
            "the retained descriptor is at fd {scratch}: {}",
            scratch == 3
        );
        println!(
            "it still reads what it held: {}",
            read(scratch) == b"needed",
        );
        println!(
            "the unrelated descriptor is closed: {}",
            unrelated == scratch || is_closed(unrelated),
        );
        println!(
            "the original descriptor number is closed: {}",
            needed == scratch || is_closed(needed),
        );
        println!("{REPORT_END}");

        eprintln!("the child still reaches stderr");

        // libtest would otherwise tear down through descriptors that are gone.
        std::io::Write::flush(&mut std::io::stdout()).expect("flushing stdout");
        std::process::exit(0);
    }

    fn open(path: &std::path::Path, content: &[u8]) -> std::fs::File {
        std::fs::write(path, content).expect("writing the fixture");
        std::fs::File::open(path).expect("opening the fixture")
    }

    fn read(fd: RawFd) -> Vec<u8> {
        let mut buffer = [0u8; 64];
        // SAFETY: `buffer` outlives the call and its length is its own.
        let read = unsafe { libc::pread(fd, buffer.as_mut_ptr().cast(), buffer.len(), 0) };
        assert!(
            read >= 0,
            "reading fd {fd}: {}",
            std::io::Error::last_os_error()
        );
        buffer[..read as usize].to_vec()
    }

    fn is_closed(fd: RawFd) -> bool {
        // SAFETY: a query of one descriptor number, which is safe whether or
        // not it names anything.
        let queried = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        queried < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EBADF)
    }

    /// Records what the launch sequence asked of libkrun, without a VM.
    #[derive(Default)]
    struct Recording {
        calls: Mutex<Vec<String>>,
        refuse_landlock: bool,
    }

    impl Recording {
        fn record(&self, call: String) -> anyhow::Result<()> {
            self.calls.lock().unwrap().push(call);
            Ok(())
        }

        fn calls(&self) -> String {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|call| format!("{call}\n"))
                .collect()
        }
    }

    impl crate::krun::Krun for Recording {
        fn init_log(&self, target: RawFd, debug: bool) -> anyhow::Result<()> {
            self.record(format!("init_log(target={target}, debug={debug})"))
        }

        fn create_ctx(&self) -> anyhow::Result<u32> {
            self.record("create_ctx()".to_string())?;
            Ok(7)
        }

        fn set_vm_config(&self, ctx: u32, vcpus: u8, memory_mib: u32) -> anyhow::Result<()> {
            self.record(format!(
                "set_vm_config(ctx={ctx}, vcpus={vcpus}, memory_mib={memory_mib})"
            ))
        }

        fn add_virtiofs3(
            &self,
            ctx: u32,
            tag: &str,
            path: &str,
            shm_size: u64,
            read_only: bool,
        ) -> anyhow::Result<()> {
            self.record(format!(
                "add_virtiofs3(ctx={ctx}, tag={tag:?}, path={path:?}, shm_size={shm_size}, read_only={read_only})"
            ))
        }

        fn add_overlay_file(
            &self,
            ctx: u32,
            path: &str,
            data: &'static [u8],
            mode: u32,
        ) -> anyhow::Result<()> {
            self.record(format!(
                "add_overlay_file(ctx={ctx}, path={path:?}, len={}, mode={mode:o})",
                data.len()
            ))
        }

        fn add_overlay_dir(
            &self,
            ctx: u32,
            tag: &str,
            path: &str,
            mode: u32,
        ) -> anyhow::Result<()> {
            self.record(format!(
                "add_overlay_dir(ctx={ctx}, tag={tag:?}, path={path:?}, mode={mode:o})"
            ))
        }

        fn add_scratch_disk(&self, ctx: u32, id: &str, path: &str) -> anyhow::Result<()> {
            self.record(format!(
                "add_scratch_disk(ctx={ctx}, id={id:?}, path={path:?})"
            ))
        }

        fn add_net_tap(&self, ctx: u32, tap: &str, mac: &[u8; 6]) -> anyhow::Result<()> {
            let mac: Vec<String> = mac.iter().map(|byte| format!("{byte:02x}")).collect();
            self.record(format!(
                "add_net_tap(ctx={ctx}, tap={tap:?}, mac={})",
                mac.join(":")
            ))
        }

        fn disable_implicit_vsock(&self, ctx: u32) -> anyhow::Result<()> {
            self.record(format!("disable_implicit_vsock(ctx={ctx})"))
        }

        fn add_vsock(&self, ctx: u32, tsi_features: u32) -> anyhow::Result<()> {
            self.record(format!("add_vsock(ctx={ctx}, tsi_features={tsi_features})"))
        }

        fn add_vsock_port2(
            &self,
            ctx: u32,
            port: u32,
            path: &str,
            listen: bool,
        ) -> anyhow::Result<()> {
            self.record(format!(
                "add_vsock_port2(ctx={ctx}, port={port}, path={path:?}, listen={listen})"
            ))
        }

        fn disable_implicit_console(&self, ctx: u32) -> anyhow::Result<()> {
            self.record(format!("disable_implicit_console(ctx={ctx})"))
        }

        fn add_console(
            &self,
            ctx: u32,
            input: RawFd,
            output: RawFd,
            error: RawFd,
        ) -> anyhow::Result<()> {
            self.record(format!(
                "add_console(ctx={ctx}, input={input}, output={output}, error={error})"
            ))
        }

        fn restrict_self(&self, rules: &[crate::landlock::Rule]) -> anyhow::Result<()> {
            for rule in rules {
                self.record(format!("restrict_self: {:?} {:?}", rule.access, rule.path))?;
            }
            if self.refuse_landlock {
                anyhow::bail!("the recording implementation refuses the Landlock ruleset");
            }
            Ok(())
        }

        fn start_enter(&self, ctx: u32) -> anyhow::Result<Infallible> {
            self.record(format!("start_enter(ctx={ctx})"))?;
            anyhow::bail!("the recording implementation does not start a VM")
        }
    }

    /// Fixed descriptors, so the sequence is the only thing the snapshot can
    /// move on.
    fn base() -> Machine {
        Machine {
            vcpus: 2,
            memory_mib: 1024,
            debug: false,
            connector_mount: "/tmp/connector-mounts-0/mount-acme".to_string(),
            persistent_disk: false,
            overlays: vec![
                Overlay {
                    path: "flow-connector-guest-init",
                    data: b"<the guest init ELF>",
                    mode: 0o100755,
                },
                Overlay {
                    path: ".krun_config.json",
                    data: b"{\"Cmd\":[],\"WorkingDir\":\"/\",\"Env\":[]}",
                    mode: 0o100644,
                },
            ],
            scratch_path: "/proc/self/fd/3".to_string(),
            console: Console {
                input: 4,
                output: 1,
                error: 2,
            },
        }
    }
}
