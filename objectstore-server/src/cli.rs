//! Command-line interface for the objectstore server.
//!
//! This module defines the CLI argument structure and dispatches to the
//! appropriate command implementation. The main entry point is [`execute`].

use std::fs::File;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use anyhow::Result;
use argh::FromArgs;

use crate::config::Config;
use crate::{healthcheck, observability, web};

// Retained for compatibility with deployments that still invoke `down`.
// Health checks no longer inspect this marker.
const SHUTDOWN_MARKER_PATH: &str = "/tmp/objectstore.down";

/// Objectstore API webserver.
#[derive(Debug, FromArgs)]
struct Args {
    /// path to the YAML configuration file
    #[argh(option, short = 'c')]
    pub config: Option<PathBuf>,

    #[argh(subcommand)]
    pub command: Command,
}

#[derive(Debug, FromArgs)]
#[argh(subcommand)]
enum Command {
    Run(RunCommand),
    Healthcheck(HealthcheckCommand),
    Version(VersionCommand),
    Sleep(SleepCommand),
    Down(DownCommand),
}

/// run the objectstore web server
#[derive(Debug, FromArgs)]
#[argh(subcommand, name = "run")]
struct RunCommand {}

/// perform a healthcheck against the running objectstore web server
///
/// This command checks if the objectstore server is available on the configured host and port. This
/// is used for Docker healthchecks.
#[derive(Debug, FromArgs)]
#[argh(subcommand, name = "healthcheck")]
struct HealthcheckCommand {}

/// print the objectstore server version
#[derive(Default, Debug, FromArgs)]
#[argh(subcommand, name = "version")]
struct VersionCommand {}

/// sleep for the specified number of seconds
#[derive(Debug, FromArgs)]
#[argh(subcommand, name = "sleep")]
struct SleepCommand {
    #[argh(positional)]
    seconds: u64,
}

/// create the legacy shutdown marker and optionally sleep
#[derive(Debug, FromArgs)]
#[argh(subcommand, name = "down")]
struct DownCommand {
    /// seconds to sleep after creating the marker file
    #[argh(positional)]
    sleep_seconds: Option<u64>,
}

/// Bootstrap the runtime and execute the CLI command.
pub fn execute() -> Result<()> {
    let args: Args = argh::from_env();

    // Special switch to just print the version and exit.
    if let Command::Version(_) = args.command {
        println!("{}", env!("OBJECTSTORE_RELEASE"));
        return Ok(());
    }

    if let Command::Sleep(SleepCommand { seconds }) = args.command {
        thread::sleep(Duration::from_secs(seconds));
        return Ok(());
    }

    if let Command::Down(DownCommand { sleep_seconds }) = args.command {
        File::create(SHUTDOWN_MARKER_PATH)?;
        if let Some(seconds) = sleep_seconds {
            thread::sleep(Duration::from_secs(seconds));
        }
        return Ok(());
    }

    // With crash reporting enabled, `init_sentry` re-executes this binary as a crash reporter
    // that runs everything up to `init_sentry` again. Keep the code above it free of side
    // effects that only the server should have.
    let config = Config::load(args.config.as_deref())?;

    // Ensure a rustls crypto provider is installed, required in the Docker image. The crash
    // reporter needs it too, to upload minidumps.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("Failed to install rustls crypto provider"))?;

    // Sentry should be initialized before creating the async runtime. Only the server gets a
    // crash reporter, so `healthcheck` runs do not spawn one each.
    let crash_reporting = matches!(args.command, Command::Run(_));
    let _sentry_guard = observability::init_sentry(&config, crash_reporting);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("main-rt")
        .enable_all()
        .worker_threads(config.runtime.worker_threads)
        .build()?;
    let _runtime_guard = runtime.enter();

    objectstore_log::init(&config.logging);
    objectstore_log::debug!(?config);

    objectstore_metrics::init(&config.metrics)?;

    runtime.block_on(async move {
        match args.command {
            Command::Run(RunCommand {}) => {
                // Initialize sentry-options only when starting the server. This prevents
                // healthcheck failures due to invalid options.
                objectstore_options::init()?;
                web::server(config).await
            }
            Command::Healthcheck(HealthcheckCommand {}) => healthcheck::healthcheck(config).await,
            Command::Version(VersionCommand {})
            | Command::Sleep(SleepCommand { .. })
            | Command::Down(DownCommand { .. }) => {
                unreachable!()
            }
        }
    })
}
