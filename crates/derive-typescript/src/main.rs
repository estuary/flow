use tracing_subscriber::EnvFilter;

fn main() {
    tracing_subscriber::fmt::fmt()
        .with_env_filter(EnvFilter::from_env("LOG_LEVEL"))
        .with_writer(std::io::stderr)
        .json()
        .init();

    let Err(error) = derive_typescript::run() else {
        return;
    };
    // The final log's message becomes the task's error. A user program which
    // exits with a code has logged its own error, so ours would mask it.
    if let Some(code) = error
        .downcast_ref::<typescript_connector::Exited>()
        .and_then(|typescript_connector::Exited(status)| status.code())
    {
        std::process::exit(code);
    }
    // Use anyhow's compact format, as the runtime's log decoder cannot structure a multi-line Debug.
    tracing::error!("{error:#}");
    std::process::exit(1);
}
