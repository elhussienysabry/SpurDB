// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The `spurdb` command line: `start-server`, `load-sample-traces` and help.

mod query_service;
mod writer;

use std::future::Future;
use tokio::sync::watch;
use tokio::task::JoinSet;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug, PartialEq, Eq)]
enum Command {
    StartServer {
        storage_path: String,
        write: bool,
        read: bool,
    },
    LoadSampleTraces {
        num_traces: usize,
        url: String,
        seed: String,
    },
    Help,
}

const HELP: &str = "\
Usage: spurdb <command>

Commands:
  start-server --storage-path PATH [--services writer|query_service|writer,query_service]
      Runs the server. PATH is where tables are stored: a local directory or file://, s3:// or gs:// URL.
      Traces go to PATH/default_db/traces/traces_table (SPURDB_DATABASE_NAME, SPURDB_TRACE_TABLE_NAME).
      --services defaults to writer,query_service; query_service always includes the dashboard.
      Addresses: SPURDB_WRITER_HOST, SPURDB_GRPC_ADDR (or off), SPURDB_QUERY_HOST,
      SPURDB_DASHBOARD_HOST.
  load-sample-traces [--num-traces 100] [--url http://127.0.0.1:4318] [--seed 1]
      Sends synthetic agent traces (100 by default, about 1,000 spans; at most 10000) as standard OTLP
      to a running server.
  help
      Prints this help.";

fn is_help(arg: &str) -> bool {
    matches!(arg, "help" | "--help" | "-h")
}

fn command(args: &[String]) -> Result<Command> {
    match args {
        [] => Ok(Command::Help),
        [arg] if is_help(arg) => Ok(Command::Help),
        [cmd, rest @ ..] if cmd == "start-server" => start_server(rest),
        [cmd, rest @ ..] if cmd == "load-sample-traces" => load_sample_traces(rest),
        [cmd, ..] => Err(format!("unknown command {cmd}; use spurdb --help").into()),
    }
}

/// `start-server --storage-path PATH [--services LIST]`, flags in any order.
fn start_server(args: &[String]) -> Result<Command> {
    if let [arg] = args {
        if is_help(arg) {
            return Ok(Command::Help);
        }
    }
    let (mut storage_path, mut services) = (None, None);
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (arg.as_str(), None),
        };
        let slot = match flag {
            "--storage-path" => &mut storage_path,
            "--services" => &mut services,
            _ => {
                return Err(
                    format!("unknown start-server argument {arg}; use spurdb --help").into(),
                )
            }
        };
        if slot.is_some() {
            return Err(format!("{flag} given twice").into());
        }
        *slot = Some(match inline {
            Some(value) => value,
            None => rest
                .next()
                .ok_or_else(|| format!("{flag} needs a value"))?
                .clone(),
        });
    }
    let storage_path = storage_path
        .filter(|p| !p.trim().is_empty())
        .ok_or("start-server needs --storage-path PATH: a local directory or a file://, s3:// or gs:// URL")?;
    let services = services.as_deref().unwrap_or("writer,query_service");
    let (mut write, mut read) = (false, false);
    for service in services.split(',') {
        match service {
            "writer" if !write => write = true,
            "query_service" if !read => read = true,
            _ => {
                return Err(
                    "--services expects writer, query_service, or writer,query_service; query_service includes the dashboard"
                        .into(),
                )
            }
        }
    }
    Ok(Command::StartServer {
        storage_path,
        write,
        read,
    })
}

/// `load-sample-traces [--num-traces N] [--url URL] [--seed SEED]`, in any order.
fn load_sample_traces(flags: &[String]) -> Result<Command> {
    if let [arg] = flags {
        if is_help(arg) {
            return Ok(Command::Help);
        }
    }
    use crate::writer::sample_traces::{DEFAULT_TRACES, MAX_TRACES};
    let (mut num_traces, mut url, mut seed) = (
        DEFAULT_TRACES.to_string(),
        "http://127.0.0.1:4318".to_string(),
        "1".to_string(),
    );
    let mut rest = flags.iter();
    while let Some(flag) = rest.next() {
        let slot = match flag.as_str() {
            "--num-traces" => &mut num_traces,
            "--url" => &mut url,
            "--seed" => &mut seed,
            _ => {
                return Err(
                    format!("unknown load-sample-traces flag {flag}; use spurdb --help").into(),
                )
            }
        };
        *slot = rest
            .next()
            .ok_or_else(|| format!("{flag} needs a value"))?
            .clone();
    }
    let num_traces = num_traces
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=MAX_TRACES).contains(n))
        .ok_or_else(|| format!("--num-traces must be a number from 1 to {MAX_TRACES}"))?;
    Ok(Command::LoadSampleTraces {
        num_traces,
        url,
        seed,
    })
}

pub fn main() -> std::process::ExitCode {
    match real_main() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!(
                "Error: {}",
                crate::common::telemetry::redact(&format!("{e:?}"))
            );
            std::process::ExitCode::FAILURE
        }
    }
}

fn real_main() -> Result<()> {
    let command = command(&std::env::args().skip(1).collect::<Vec<_>>())?;
    if command == Command::Help {
        println!("{HELP}");
        return Ok(());
    }
    // A client of a running writer: no server configuration or resource checks.
    if let Command::LoadSampleTraces {
        num_traces,
        url,
        seed,
    } = &command
    {
        let sent = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(crate::writer::sample_traces::send(url, seed, *num_traces));
        match sent {
            Ok(written) => println!(
                "wrote {} traces ({} spans) to {url}",
                written.traces, written.spans
            ),
            // A user-facing message, not a debug-formatted error.
            Err(e) => {
                eprintln!("Error: {e}");
                std::process::exit(1);
            }
        }
        return Ok(());
    }
    crate::common::config::ensure_aws_region();
    let workers = if matches!(command, Command::StartServer { write: true, .. }) {
        crate::common::compute_resources::check_env()?;
        crate::common::compute_resources::writer_io_threads()?.get()
    } else {
        crate::common::compute_resources::available_cores().get()
    };
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime
        .worker_threads(workers)
        .thread_name("spurdb-reactor")
        .enable_all();
    if cfg!(debug_assertions) {
        runtime.thread_stack_size(crate::writer::decoder::DEBUG_WORKER_STACK_BYTES);
    }
    runtime.build()?.block_on(async {
        match command {
            Command::StartServer {
                storage_path,
                write,
                read,
            } => run(&storage_path, write, read).await,
            Command::LoadSampleTraces { .. } | Command::Help => unreachable!(),
        }
    })
}

async fn run(storage_path: &str, write_enabled: bool, read_enabled: bool) -> Result<()> {
    crate::common::telemetry::init_tracing()?;
    let metrics = crate::common::telemetry::init_metrics()?;
    let (stop, stopped) = watch::channel(false);
    let writer = if write_enabled {
        Some(
            writer::prepare(
                crate::common::config::Config::from_env(storage_path)?,
                Some(metrics.clone()),
            )
            .await?,
        )
    } else {
        None
    };
    // The writer creates a fresh Iceberg table before the reader opens it.
    let reader = if read_enabled {
        Some(query_service::prepare(storage_path, metrics.clone()).await?)
    } else {
        None
    };
    let runtime_metrics =
        crate::common::telemetry::spawn_runtime_metrics(std::time::Duration::from_secs(5));
    let mut tasks = JoinSet::new();
    if let Some(writer) = writer {
        spawn_service(&mut tasks, stop.clone(), writer.serve(stopped.clone()));
    }
    if let Some(reader) = reader {
        reader.spawn(&mut tasks, &stop, &stopped);
    }
    let signal = tokio::spawn(async move {
        shutdown_signal().await;
        let _ = stop.send(true);
    });
    let result = finish_services(&mut tasks).await;
    signal.abort();
    runtime_metrics.abort();
    result
}

fn spawn_service(
    tasks: &mut JoinSet<Result<()>>,
    stop: watch::Sender<bool>,
    service: impl Future<Output = Result<()>> + Send + 'static,
) {
    tasks.spawn(async move {
        // Catch panics in the service task too, so siblings can drain.
        let result = tokio::spawn(service).await;
        let _ = stop.send(true);
        result?
    });
}

async fn finish_services(tasks: &mut JoinSet<Result<()>>) -> Result<()> {
    let mut failure = None;
    while let Some(result) = tasks.join_next().await {
        let result = result
            .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
            .and_then(|r| r);
        if let Err(error) = result {
            tracing::error!(error = %crate::common::telemetry::redact(&error.to_string()), "service failed");
            failure.get_or_insert(error);
        }
    }
    failure.map_or(Ok(()), Err)
}

async fn wait_for_shutdown(mut stopped: watch::Receiver<bool>) {
    let _ = stopped.wait_for(|s| *s).await;
}

async fn shutdown_signal() {
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => tracing::info!("received SIGINT, shutting down"),
        _ = terminate => tracing::info!("received SIGTERM, shutting down"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Command> {
        command(&args.iter().map(|a| a.to_string()).collect::<Vec<_>>())
    }

    fn server(storage_path: &str, write: bool, read: bool) -> Command {
        Command::StartServer {
            storage_path: storage_path.into(),
            write,
            read,
        }
    }

    #[test]
    fn start_server_defaults_to_both_services_and_read_includes_ui() {
        const P: [&str; 3] = ["start-server", "--storage-path", "/data"];
        let with = |extra: &[&str]| parse(&[&P[..], extra].concat());
        let both = server("/data", true, true);
        assert_eq!(with(&[]).unwrap(), both);
        assert_eq!(
            with(&["--services", "writer"]).unwrap(),
            server("/data", true, false)
        );
        assert_eq!(
            with(&["--services=query_service"]).unwrap(),
            server("/data", false, true)
        );
        assert_eq!(with(&["--services", "query_service,writer"]).unwrap(), both);
        for value in [
            "ui",
            "write",
            "read",
            "query_service,ui",
            "",
            "writer,",
            "writer,writer",
            "other",
        ] {
            assert!(with(&["--services", value]).is_err(), "{value}");
        }
        assert!(with(&["--services"]).is_err());
        assert!(with(&["--services", "writer", "ignored"]).is_err());
    }

    #[test]
    fn start_server_requires_a_storage_path_in_any_position() {
        for args in [
            &[
                "start-server",
                "--storage-path",
                "s3://b/p",
                "--services",
                "writer",
            ][..],
            &[
                "start-server",
                "--services",
                "writer",
                "--storage-path",
                "s3://b/p",
            ],
            &[
                "start-server",
                "--services=writer",
                "--storage-path=s3://b/p",
            ],
        ] {
            assert_eq!(
                parse(args).unwrap(),
                server("s3://b/p", true, false),
                "{args:?}"
            );
        }
        for args in [
            &["start-server"][..],
            &["start-server", "--services", "writer"],
            &["start-server", "--storage-path"],
            &["start-server", "--storage-path", ""],
            &[
                "start-server",
                "--storage-path",
                "/a",
                "--storage-path",
                "/b",
            ],
            &["start-server", "/data"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        let missing = parse(&["start-server"]).unwrap_err().to_string();
        assert!(missing.contains("--storage-path"), "{missing}");
    }

    #[test]
    fn load_sample_traces_takes_optional_flags_in_any_order() {
        assert_eq!(
            parse(&["load-sample-traces"]).unwrap(),
            Command::LoadSampleTraces {
                num_traces: 100,
                url: "http://127.0.0.1:4318".into(),
                seed: "1".into(),
            }
        );
        assert_eq!(
            parse(&[
                "load-sample-traces",
                "--seed",
                "2",
                "--url",
                "http://h:1",
                "--num-traces",
                "13"
            ])
            .unwrap(),
            Command::LoadSampleTraces {
                num_traces: 13,
                url: "http://h:1".into(),
                seed: "2".into(),
            }
        );
        assert!(
            parse(&["load-sample-traces", "--url"]).is_err(),
            "a flag needs a value"
        );
        assert!(
            parse(&["load-sample-traces", "--port", "1"]).is_err(),
            "unknown flag"
        );
        for n in ["0", "10001", "-1", "ten", ""] {
            assert!(
                parse(&["load-sample-traces", "--num-traces", n]).is_err(),
                "{n}"
            );
        }
        assert!(parse(&["load-sample-traces", "--num-traces", "10000"]).is_ok());
    }

    #[test]
    fn no_command_prints_help_and_old_spellings_are_rejected() {
        for args in [
            &[][..],
            &["help"],
            &["--help"],
            &["-h"],
            &["start-server", "--help"],
            &["load-sample-traces", "-h"],
        ] {
            assert_eq!(parse(args).unwrap(), Command::Help, "{args:?}");
        }
        for args in [
            &["--services", "writer"][..],
            &["--services=writer"],
            &["sample-traces"],
            &["serve"],
            &["help", "start-server"],
            &["expire-snapshots"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[tokio::test]
    async fn service_failure_waits_for_sibling_cleanup() {
        let (stop, stopped) = watch::channel(false);
        let (started, draining) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let (cleaned, cleanup) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        spawn_service(&mut tasks, stop.clone(), async {
            Err("listener failed".into())
        });
        spawn_service(&mut tasks, stop, async move {
            wait_for_shutdown(stopped).await;
            started.send(()).unwrap();
            released.await.unwrap();
            cleaned.send(()).unwrap();
            Ok(())
        });
        let finishing = tokio::spawn(async move { finish_services(&mut tasks).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), draining)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !finishing.is_finished(),
            "server exited before cleanup finished"
        );
        release.send(()).unwrap();
        assert!(finishing.await.unwrap().is_err());
        cleanup.await.unwrap();
    }

    #[tokio::test]
    async fn service_panic_stops_siblings() {
        let (stop, stopped) = watch::channel(false);
        let mut tasks = JoinSet::new();
        spawn_service(&mut tasks, stop.clone(), async { panic!("service panic") });
        spawn_service(&mut tasks, stop, async move {
            wait_for_shutdown(stopped).await;
            Ok(())
        });
        assert!(tokio::time::timeout(
            std::time::Duration::from_secs(2),
            finish_services(&mut tasks)
        )
        .await
        .unwrap()
        .is_err());
    }
}
