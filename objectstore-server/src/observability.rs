//! Initialization of Sentry error reporting.
//!
//! Call [`init_sentry`] during server startup before creating the Tokio runtime so it can
//! instrument async tasks from the start. Tracing subscriber initialization (including the
//! Sentry tracing layers) is handled by [`objectstore_log::init`].
//!
//! # Native crash reporting
//!
//! With `crash_reporting` enabled and [`crashes_dir`] set, [`init_sentry`] adds the SDK's
//! minidump integration. Inside `sentry::init`, the integration re-executes the current binary
//! with the same arguments as a crash reporter process. That process runs `main` up to
//! `sentry::init`, then serves minidump requests and exits without returning. Everything that
//! runs before [`init_sentry`] therefore runs in both processes and must not have side effects
//! that only the server should have.
//!
//! The crash reporter does not receive scope changes from the server, since syncing them over
//! IPC costs a message per change. Crash events carry the client options (release,
//! environment, server name) and the configured [`tags`] only.
//!
//! [`crashes_dir`]: crate::config::Sentry::crashes_dir
//! [`tags`]: crate::config::Sentry::tags

use std::collections::BTreeMap;
use std::path::Path;

use secrecy::ExposeSecret;
use sentry::integrations::minidump::MinidumpIntegration;

use crate::config::Config;

/// The full release name including the objectstore version and SHA.
const RELEASE: &str = std::env!("OBJECTSTORE_RELEASE");

/// Environment variable that marks the crash reporter process.
const CRASH_REPORTER_ENV_VAR: &str = "_OBJECTSTORE_CRASH_REPORTER_PROCESS";

/// Initializes the Sentry error-reporting client, if a DSN is configured.
///
/// Returns `None` when `config.sentry.dsn` is not set. The returned
/// [`sentry::ClientInitGuard`] must be kept alive for the duration of the process;
/// dropping it flushes the event queue and shuts down the Sentry client.
///
/// When `crash_reporting` is `true` and [`crashes_dir`](crate::config::Sentry::crashes_dir) is
/// set, this also starts the native crash reporter. In the crash reporter process itself, this
/// function never returns. See the [module docs](self) for details.
pub fn init_sentry(config: &Config, crash_reporting: bool) -> Option<sentry::ClientInitGuard> {
    let config = &config.sentry;
    let dsn = config.dsn.as_ref()?.expose_secret().as_str();

    let traces_sample_rate = config.traces_sample_rate;
    let inherit_sampling_decision = config.inherit_sampling_decision;
    let mut options = sentry::ClientOptions::new()
        .release(RELEASE)
        .sample_rate(config.sample_rate)
        .traces_sampler(move |ctx| {
            if let Some(sampled) = ctx.sampled()
                && inherit_sampling_decision
            {
                f32::from(sampled)
            } else {
                traces_sample_rate
            }
        })
        .attach_stacktrace(config.attach_stacktrace)
        .debug(config.debug)
        .transport_channel_capacity(config.transport_channel_capacity);

    match dsn.parse::<sentry::types::Dsn>() {
        Ok(_) => options = options.dsn(dsn),
        Err(error) => {
            // Sentry is initialized before the tracing subscriber, so a `warn!` here would be
            // dropped. Write to stderr instead to make the misconfiguration visible.
            eprintln!("WARN: invalid Sentry DSN, error reporting is disabled: {error}");
        }
    }
    if let Some(environment) = &config.environment {
        options = options.environment(environment.clone());
    }
    if let Some(server_name) = &config.server_name {
        options = options.server_name(server_name.clone());
    }
    if crash_reporting && let Some(crashes_dir) = &config.crashes_dir {
        options = options.add_integration(minidump_integration(crashes_dir, &config.tags));
    }

    // In the crash reporter process, this call never returns.
    let guard = sentry::init(options);

    sentry::configure_scope(|scope| {
        for (k, v) in &config.tags {
            scope.set_tag(k, v);
        }
    });

    Some(guard)
}

/// Builds the minidump integration that reports native crashes of the server.
///
/// Scope sync is deliberately not used, so the configured `tags` are applied in the crash
/// reporter right before the crash event is sent.
fn minidump_integration(
    crashes_dir: &Path,
    tags: &BTreeMap<String, String>,
) -> MinidumpIntegration {
    let tags = tags.clone();
    MinidumpIntegration::new()
        .crashes_dir(crashes_dir)
        .server_env_var(CRASH_REPORTER_ENV_VAR)
        .process_name("objectstore-crash-reporter")
        .before_capture(move |scope, path| {
            for (k, v) in &tags {
                scope.set_tag(k, v);
            }
            // Logging is not initialized in the crash reporter process.
            eprintln!("captured minidump at {}", path.display());
        })
}
