use anyhow::Context;
use std::io::Write;
use std::path::Path;

/// Generated entry point of a project, which its connector runs. It's within
/// the project's generated files, so that the user's own paths are their own.
pub const ENTRY: &str = "flow_generated/main.ts";

/// Directory of generated TypeScript modules, which a project's `deno.json`
/// maps as `flow/`.
pub const GENERATED_PREFIX: &str = "flow_generated/typescript";

pub const DENO_MISSING: &str = "The Deno runtime is a prerequisite for TypeScript but could not be found. Please install Deno from https://deno.com";

// Use the project's lock as-is, failing if it doesn't pin every import.
const FROZEN: &str = "--frozen";

/// Error of a user program which exited unsuccessfully. Its stderr is
/// inherited, so its own logs report why, and a connector exits with its
/// status rather than logging an error of its own.
#[derive(Debug)]
pub struct Exited(pub std::process::ExitStatus);

impl std::fmt::Display for Exited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "user program exited with {}", self.0)
    }
}

impl std::error::Error for Exited {}

/// A Deno project staged into a temporary directory.
pub struct Staged {
    dir: tempfile::TempDir,
    // Does every `deno` invocation use the project's lock as-is?
    frozen: bool,
}

impl Staged {
    /// Stage `files` at their paths within a new temporary project.
    /// Each path must be relative to the project, which validation enforces.
    ///
    /// A project which lists a lock is `frozen`, and is run under exactly
    /// that lock. Otherwise Deno resolves its imports anew as it runs.
    pub fn stage<'a>(
        files: impl IntoIterator<Item = (&'a str, &'a str)>,
        frozen: bool,
    ) -> anyhow::Result<Self> {
        let dir = tempfile::TempDir::new().context("creating temporary project directory")?;
        let project = Self { dir, frozen };

        for (path, content) in files {
            let target = project.root().join(path);

            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("failed to create directory of file {path}"))?;
            }
            std::fs::write(&target, content)
                .with_context(|| format!("failed to write file {path}"))?;
        }
        Ok(project)
    }

    pub fn root(&self) -> &Path {
        self.dir.path()
    }

    /// Check the project as Validate does. A frozen project's lock must pin
    /// every import. Its errors name `entry`, the task's own module, which
    /// the user's own `deno install` resolves from. Then, the project must
    /// type-check from the generated entry point.
    pub fn check(&self, entry: &str) -> anyhow::Result<()> {
        if self.frozen {
            let output = self
                .deno()
                .args(["install", FROZEN, "--entrypoint", ENTRY])
                .output()
                .context(DENO_MISSING)?;

            if !output.status.success() {
                return Err(anyhow::anyhow!(
                    self.relative(&String::from_utf8_lossy(&output.stderr))
                ))
                .context(format!(
                    "the project's {} is out of date with its imports: run `deno install --entrypoint {entry}` to update it",
                    crate::LOCK,
                ));
            }
        }

        let output = self
            .deno()
            .arg("check")
            .args(self.frozen.then_some(FROZEN))
            .arg(ENTRY)
            .output()
            .context(DENO_MISSING)?;

        if !output.status.success() {
            anyhow::bail!(self.relative(&String::from_utf8_lossy(&output.stderr)));
        }
        Ok(())
    }

    /// Build a Command which runs the project's entry point with `args`,
    /// under Deno `permissions`. A connector gives every run the same
    /// permissions, so that its modules load alike for each request.
    pub fn command(&self, permissions: &[&str], args: &[&str]) -> std::process::Command {
        let mut command = self.deno();
        command
            .arg("run")
            .args(permissions)
            .args(self.frozen.then_some(FROZEN))
            .arg(ENTRY)
            .args(args);
        command
    }

    /// Run the project's entry point (as `command`) with `stdin`, returning
    /// its stdout. Its stderr is inherited.
    pub fn run(
        &self,
        permissions: &[&str],
        args: &[&str],
        stdin: &[u8],
    ) -> anyhow::Result<Vec<u8>> {
        let mut child = self
            .command(permissions, args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .context(DENO_MISSING)?;

        let mut child_stdin = child.stdin.take().unwrap();
        child_stdin.write_all(stdin)?;
        std::mem::drop(child_stdin);

        let output = child.wait_with_output()?;

        if !output.status.success() {
            return Err(Exited(output.status).into());
        }
        Ok(output.stdout)
    }

    /// Hand off a session to the project's entry point (as `command`), which
    /// is given `open` and then the remainder of `requests`. Its stdout and
    /// stderr are inherited.
    pub fn hand_off(
        &self,
        permissions: &[&str],
        open: &impl serde::Serialize,
        requests: std::io::BufReader<std::io::Stdin>,
    ) -> anyhow::Result<()> {
        let mut open = serde_json::to_vec(open).unwrap();
        open.push(b'\n');

        let mut child = self
            .command(permissions, &[])
            .stdin(std::process::Stdio::piped())
            .spawn()
            .context(DENO_MISSING)?;

        // The program may exit before consuming all of its requests,
        // in which case its exit status is the error to report.
        let mut child_stdin = child.stdin.take().unwrap();
        let _ = std::thread::spawn(move || {
            let _ = child_stdin.write_all(&open);
            let _ = std::io::copy(&mut requests.buffer(), &mut child_stdin);
            let _ = std::io::copy(&mut requests.into_inner(), &mut child_stdin);
        });

        let status = child.wait()?;
        if !status.success() {
            return Err(Exited(status).into());
        }
        Ok(())
    }

    /// Rewrite absolute paths of the project to be relative to it, which
    /// mirrors the layout of the user's own project.
    fn relative(&self, text: &str) -> String {
        relative_to(text, self.root())
    }

    // A `deno` command run within the project, under its `deno.json`.
    // Deno colors its output even when it isn't a terminal, and the runtime
    // reports a connector's output (and its final error) verbatim.
    fn deno(&self) -> std::process::Command {
        let mut command = std::process::Command::new("deno");
        command.current_dir(self.root()).env("NO_COLOR", "1");
        command
    }
}

/// Rewrite absolute paths (or URLs) of a staged project's `root` within
/// `text` to be relative to it.
fn relative_to(text: &str, root: &Path) -> String {
    let url = url::Url::from_directory_path(root).expect("project root is absolute");
    let path = format!("{}/", root.display());

    // The URL goes first, because it contains the path.
    text.replace(url.as_str(), "").replace(&path, "")
}

#[cfg(test)]
mod test {
    #[test]
    fn output_paths_are_relative_to_the_project() {
        let output = concat!(
            "error: TS2322 at file:///tmp/.tmpABC/orders/mod.ts:12:5\n",
            "    at file:///tmp/.tmpABC/flow_generated/typescript/acmeCo/orders.ts:40:3\n",
            "    at /tmp/.tmpABC/flow_generated/main.ts:7:1\n",
        );
        insta::assert_snapshot!(super::relative_to(output, std::path::Path::new("/tmp/.tmpABC")), @r#"
        error: TS2322 at orders/mod.ts:12:5
            at flow_generated/typescript/acmeCo/orders.ts:40:3
            at flow_generated/main.ts:7:1
        "#);
    }
}
