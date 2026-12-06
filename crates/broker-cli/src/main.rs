//! `robotraconteur-broker`: a standalone ManagedTransport broker with the default policy
//! (same user plus optional token).
//!
//! ```text
//! robotraconteur-broker --socket /run/user/1000/app/broker.sock --scheme rr+workers \
//!     --token-file ~/.config/app/token -- python3 main.py
//! ```
//!
//! With a trailing command, the broker launches it as a trusted member on an inherited socket
//! (`ROBOTRACONTEUR_MANAGED_BROKERS=<schemes>@fd:N`) and exits with its exit code when it ends.
//! `[[spawn]]` entries in the TOML config launch further members the same way.

use clap::Parser;
use robotraconteur_broker::{BrokerBuilder, BrokerEvent, BrokerOptions, DefaultPolicy};
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser, Debug, Default)]
#[command(name = "robotraconteur-broker", version, about = "Robot Raconteur ManagedTransport broker")]
struct Cli {
    /// Control socket path (default: $XDG_RUNTIME_DIR/robotraconteur-broker/broker.sock)
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Data socket path for proxied connections (default: next to the control socket)
    #[arg(long)]
    data_socket: Option<PathBuf>,
    /// Private directory for direct-mode listeners (default: next to the control socket)
    #[arg(long)]
    listen_dir: Option<PathBuf>,
    /// TOML configuration file
    #[arg(long)]
    config: Option<PathBuf>,
    /// Token members must present (members on inherited sockets are exempt)
    #[arg(long)]
    token: Option<String>,
    /// Read the token from a file (first line)
    #[arg(long)]
    token_file: Option<PathBuf>,
    /// Scheme members may claim, and scheme of spawned members (repeatable)
    #[arg(long = "scheme")]
    schemes: Vec<String>,
    /// Ask members not to publish themselves through other transports
    #[arg(long)]
    exclusive: bool,
    /// Members close direct connections when they lose the broker
    #[arg(long)]
    close_direct_on_broker_loss: bool,
    /// Proxy every connection through the broker
    #[arg(long)]
    force_broker_mode: bool,
    /// Do not attest member identities as verified
    #[arg(long)]
    no_attest: bool,
    /// Accept members of other users (token still required if set)
    #[arg(long)]
    allow_other_users: bool,
    /// Answer direct requests before the target listens (single round trip)
    #[arg(long)]
    single_round_trip: bool,
    /// Assign `<prefix><n>` to members without a node name
    #[arg(long)]
    nodename_prefix: Option<String>,
    /// Exit when the parent process exits
    #[arg(long)]
    exit_with_parent: bool,
    /// Socket mode (octal), default 600
    #[arg(long)]
    socket_mode: Option<String>,
    /// Print the ROBOTRACONTEUR_MANAGED_BROKERS entry for the socket once ready
    #[arg(long)]
    print_env: bool,
    /// Command to launch as a member; the broker exits with its exit code
    #[arg(last = true)]
    command: Vec<String>,
}

#[derive(Deserialize, Debug, Default)]
#[serde(deny_unknown_fields)]
struct Config {
    socket: Option<PathBuf>,
    data_socket: Option<PathBuf>,
    listen_dir: Option<PathBuf>,
    token: Option<String>,
    token_file: Option<PathBuf>,
    #[serde(default)]
    schemes: Vec<String>,
    exclusive: Option<bool>,
    close_direct_on_broker_loss: Option<bool>,
    force_broker_mode: Option<bool>,
    attest: Option<bool>,
    allow_other_users: Option<bool>,
    single_round_trip: Option<bool>,
    nodename_prefix: Option<String>,
    exit_with_parent: Option<bool>,
    socket_mode: Option<String>,
    #[serde(default)]
    spawn: Vec<SpawnConfig>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
struct SpawnConfig {
    command: Vec<String>,
    #[serde(default)]
    schemes: Vec<String>,
    #[serde(default)]
    env: std::collections::HashMap<String, String>,
}

fn default_socket() -> PathBuf {
    match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(d) if !d.is_empty() => PathBuf::from(d).join("robotraconteur-broker").join("broker.sock"),
        _ => {
            // SAFETY: getuid cannot fail
            let uid = unsafe { libc::getuid() };
            PathBuf::from(format!("/tmp/robotraconteur-broker-{uid}")).join("broker.sock")
        }
    }
}

fn read_token(p: &PathBuf) -> Result<String, String> {
    let s = std::fs::read_to_string(p).map_err(|e| format!("cannot read token file {}: {e}", p.display()))?;
    Ok(s.lines().next().unwrap_or("").trim().to_string())
}

struct Settings {
    socket: PathBuf,
    data_socket: Option<PathBuf>,
    listen_dir: Option<PathBuf>,
    policy: DefaultPolicy,
    options: BrokerOptions,
    schemes: Vec<String>,
    exit_with_parent: bool,
    print_env: bool,
    spawn: Vec<SpawnConfig>,
    command: Vec<String>,
    token: Option<String>,
}

fn settings(cli: Cli) -> Result<Settings, String> {
    let cfg: Config = match &cli.config {
        Some(p) => {
            let s = std::fs::read_to_string(p).map_err(|e| format!("cannot read {}: {e}", p.display()))?;
            toml::from_str(&s).map_err(|e| format!("invalid config {}: {e}", p.display()))?
        }
        None => Config::default(),
    };
    let token = match (&cli.token, &cli.token_file, &cfg.token, &cfg.token_file) {
        (Some(t), _, _, _) => Some(t.clone()),
        (None, Some(f), _, _) => Some(read_token(f)?),
        (None, None, Some(t), _) => Some(t.clone()),
        (None, None, None, Some(f)) => Some(read_token(f)?),
        _ => None,
    }
    .filter(|t| !t.is_empty());
    let mut schemes = cli.schemes.clone();
    for s in &cfg.schemes {
        if !schemes.contains(s) {
            schemes.push(s.clone());
        }
    }
    for s in &schemes {
        if !robotraconteur_broker::proto::is_valid_scheme(s) || robotraconteur_broker::proto::is_reserved_scheme(s) {
            return Err(format!("invalid or reserved scheme \"{s}\""));
        }
    }
    let mode_s = cli.socket_mode.clone().or(cfg.socket_mode.clone()).unwrap_or_else(|| "600".into());
    let socket_mode = u32::from_str_radix(&mode_s, 8).map_err(|_| format!("invalid socket mode \"{mode_s}\""))?;
    let policy = DefaultPolicy {
        token: token.clone(),
        require_same_uid: !(cli.allow_other_users || cfg.allow_other_users.unwrap_or(false)),
        allowed_schemes: (!schemes.is_empty()).then(|| schemes.clone()),
        exclusive: cli.exclusive || cfg.exclusive.unwrap_or(false),
        close_direct_on_broker_loss: cli.close_direct_on_broker_loss || cfg.close_direct_on_broker_loss.unwrap_or(false),
        attest_verified: !cli.no_attest && cfg.attest.unwrap_or(true),
        force_broker_mode: cli.force_broker_mode || cfg.force_broker_mode.unwrap_or(false),
        assign_nodename_prefix: cli.nodename_prefix.clone().or(cfg.nodename_prefix.clone()),
        ..Default::default()
    };
    if policy.require_same_uid && socket_mode & 0o077 != 0 && policy.token.is_none() {
        eprintln!("warning: socket is accessible to other users but only same-user members are accepted");
    }
    if !policy.require_same_uid && policy.token.is_none() {
        return Err("--allow-other-users requires a token".into());
    }
    let options = BrokerOptions {
        socket_mode,
        single_round_trip: cli.single_round_trip || cfg.single_round_trip.unwrap_or(false),
        ..Default::default()
    };
    if (!cli.command.is_empty() || !cfg.spawn.is_empty()) && schemes.is_empty() {
        return Err("spawning members requires at least one --scheme".into());
    }
    Ok(Settings {
        socket: cli.socket.or(cfg.socket).unwrap_or_else(default_socket),
        data_socket: cli.data_socket.or(cfg.data_socket),
        listen_dir: cli.listen_dir.or(cfg.listen_dir),
        policy,
        options,
        schemes,
        exit_with_parent: cli.exit_with_parent || cfg.exit_with_parent.unwrap_or(false),
        print_env: cli.print_env,
        spawn: cfg.spawn,
        command: cli.command,
        token,
    })
}

fn command(argv: &[String], env: &std::collections::HashMap<String, String>) -> tokio::process::Command {
    let mut c = tokio::process::Command::new(&argv[0]);
    c.args(&argv[1..]).envs(env).kill_on_drop(true);
    c
}

#[tokio::main]
async fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("RUST_LOG").unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .try_init();
    let s = match settings(Cli::parse()) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("robotraconteur-broker: {e}");
            std::process::exit(2);
        }
    };
    std::process::exit(run(s).await);
}

async fn run(s: Settings) -> i32 {
    #[cfg(target_os = "linux")]
    if s.exit_with_parent {
        // SAFETY: prctl with PR_SET_PDEATHSIG has no memory safety implications
        unsafe {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
        }
    }
    // SAFETY: getppid cannot fail
    let parent = unsafe { libc::getppid() };

    let mut b = BrokerBuilder::new(&s.socket).policy(Arc::new(s.policy)).options(s.options);
    if let Some(d) = &s.data_socket {
        b = b.data_path(d);
    }
    if let Some(d) = &s.listen_dir {
        b = b.listen_dir(d);
    }
    let broker = match b.start().await {
        Ok(b) => b,
        Err(e) => {
            eprintln!("robotraconteur-broker: {e}");
            return 1;
        }
    };
    tracing::info!(
        "broker {} listening on {} (data {})",
        broker.broker_id(),
        s.socket.display(),
        broker.data_path().display()
    );
    if s.print_env {
        if s.schemes.is_empty() {
            eprintln!("robotraconteur-broker: --print-env needs at least one --scheme");
        } else if let Some(e) = broker.env_entry(&s.schemes, s.token.as_deref()) {
            use std::io::Write;
            println!("ROBOTRACONTEUR_MANAGED_BROKERS={e}");
            let _ = std::io::stdout().flush();
        }
    }

    let mut events = broker.subscribe();
    tokio::spawn(async move {
        while let Ok(e) = events.recv().await {
            match e {
                BrokerEvent::MemberJoined(m) => {
                    tracing::info!("member {} joined: {} {} schemes={:?}", m.id, m.nodeid, m.nodename, m.schemes)
                }
                BrokerEvent::MemberLeft(m) => tracing::info!("member {} left: {}", m.id, m.nodename),
                BrokerEvent::ServicesChanged(m) => tracing::debug!("member {} services changed", m.id),
            }
        }
    });

    let mut children = Vec::new();
    for sp in &s.spawn {
        if sp.command.is_empty() {
            continue;
        }
        let schemes = if sp.schemes.is_empty() { s.schemes.clone() } else { sp.schemes.clone() };
        match broker.spawn(&mut command(&sp.command, &sp.env), &schemes).await {
            Ok(c) => children.push(c),
            Err(e) => {
                eprintln!("robotraconteur-broker: cannot launch {:?}: {e}", sp.command);
                broker.close();
                return 1;
            }
        }
    }
    let mut main_child = if s.command.is_empty() {
        None
    } else {
        match broker.spawn(&mut command(&s.command, &Default::default()), &s.schemes).await {
            Ok(c) => Some(c),
            Err(e) => {
                eprintln!("robotraconteur-broker: cannot launch {:?}: {e}", s.command);
                broker.close();
                return 1;
            }
        }
    };

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal handler");
    let parent_gone = async {
        if !s.exit_with_parent {
            return std::future::pending::<()>().await;
        }
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            // SAFETY: getppid cannot fail
            if unsafe { libc::getppid() } != parent {
                return;
            }
        }
    };
    let main_exit = async {
        match &mut main_child {
            Some(c) => c.wait().await.ok().and_then(|st| st.code()).unwrap_or(1),
            None => std::future::pending().await,
        }
    };
    let code = tokio::select! {
        _ = tokio::signal::ctrl_c() => 0,
        _ = sigterm.recv() => 0,
        _ = parent_gone => 0,
        c = main_exit => c,
    };
    broker.close();
    // Members on inherited sockets see the broker go away; give them a moment, then kill.
    for mut c in children.into_iter().chain(main_child) {
        if tokio::time::timeout(Duration::from_secs(2), c.wait()).await.is_err() {
            let _ = c.kill().await;
        }
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_parses() {
        let c: Config = toml::from_str(
            r#"
            socket = "/tmp/x/broker.sock"
            token = "abc"
            schemes = ["rr+workers"]
            exclusive = true
            [[spawn]]
            command = ["worker", "--n", "1"]
            "#,
        )
        .unwrap();
        assert_eq!(c.spawn[0].command[0], "worker");
        let cli = Cli {
            config: None,
            schemes: vec!["rr+a".into()],
            ..Default::default()
        };
        let s = settings(cli).unwrap();
        assert_eq!(s.policy.allowed_schemes, Some(vec!["rr+a".to_string()]));
        let bad = Cli {
            schemes: vec!["rr+tcp".into()],
            ..Default::default()
        };
        assert!(settings(bad).is_err());
        let other = Cli {
            allow_other_users: true,
            ..Default::default()
        };
        assert!(settings(other).is_err());
    }
}
