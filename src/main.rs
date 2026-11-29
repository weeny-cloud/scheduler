mod api;
mod auth;
mod cluster;
mod delivery;
mod expression;
mod model;
mod raft_storage;
mod store;
mod worker;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use cluster::{Cluster, Engine};
use fs2::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use store::Database;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    Serve {
        #[arg(long, default_value = "127.0.0.1:8600")]
        listen: SocketAddr,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u16).range(1..=256))]
        delivery_concurrency: u16,
        #[arg(long, requires_all = ["cluster_listen","cluster_token"])]
        node_id: Option<u64>,
        #[arg(long, requires = "node_id")]
        cluster_listen: Option<SocketAddr>,
        #[arg(
            long,
            requires = "node_id",
            env = "WEENY_SCHEDULER_CLUSTER_TOKEN",
            hide_env_values = true
        )]
        cluster_token: Option<String>,
        #[arg(long, default_value_t = 20_000, value_parser = clap::value_parser!(u64).range(1..))]
        snapshot_interval: u64,
    },
    /// Run named Linux commands for accepted occurrences.
    Worker {
        #[arg(long, default_value = "127.0.0.1:8602")]
        listen: SocketAddr,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long, env = "WEENY_SCHEDULER_WORKER_TOKEN", hide_env_values = true)]
        token: String,
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=64))]
        concurrency: u16,
    },
    Backup {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    Restore {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        input: PathBuf,
    },
}

const DB_FILE: &str = "scheduler.sqlite";

fn lock(path: &Path) -> Result<File> {
    fs::create_dir_all(path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("scheduler.lock"))?;
    file.try_lock_exclusive()
        .context("data directory is already in use")?;
    Ok(file)
}

fn check_identity(path: &Path, id: Option<u64>, config: &model::Config) -> Result<()> {
    let marker = path.join("identity.json");
    let expected =
        serde_json::json!({"node_id":id,"account_id":config.account_id,"region":config.region});
    if marker.is_file() {
        let actual: serde_json::Value = serde_json::from_slice(&fs::read(&marker)?)?;
        ensure!(
            expected == actual,
            "data directory belongs to a different account, region or node"
        );
    } else {
        let staging = path.join("identity.tmp");
        let mut file = File::create(&staging)?;
        serde_json::to_writer(&mut file, &expected)?;
        file.sync_all()?;
        fs::rename(staging, marker)?;
        File::open(path)?.sync_all()?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Action::Serve {
            listen,
            data_dir,
            config,
            delivery_concurrency,
            node_id,
            cluster_listen,
            cluster_token,
            snapshot_interval,
        } => {
            let config: Arc<model::Config> = Arc::new(
                serde_json::from_slice(&fs::read(config)?).context("invalid Scheduler config")?,
            );
            config.validate()?;
            let _lock = lock(&data_dir)?;
            let public = tokio::net::TcpListener::bind(listen).await?;
            let internal = if let Some(addr) = cluster_listen {
                Some(tokio::net::TcpListener::bind(addr).await?)
            } else {
                None
            };
            check_identity(&data_dir, node_id, &config)?;
            let db = Database::open(&data_dir.join(DB_FILE))?;
            db.seed_default(&config.group_arn("default"))?;
            let cluster = if let (Some(id), Some(token)) = (node_id, cluster_token) {
                Some(Cluster::open(id, token, db.clone(), snapshot_interval).await?)
            } else {
                None
            };
            let engine = Engine {
                db,
                cluster: cluster.clone(),
            };
            let mut client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .connect_timeout(std::time::Duration::from_secs(2));
            if let Some(path) = &config.outbound_ca_file {
                let roots = reqwest::Certificate::from_pem_bundle(
                    &fs::read(path).context("could not read outbound CA file")?,
                )?;
                ensure!(!roots.is_empty(), "outbound CA file has no certificates");
                for root in roots {
                    client = client.add_root_certificate(root);
                }
            }
            let client = client.build()?;
            tokio::spawn(delivery::run(
                engine.clone(),
                config.clone(),
                client,
                delivery_concurrency.into(),
            ));
            let public =
                axum::serve(public, api::router(engine, config)).with_graceful_shutdown(shutdown());
            if let (Some(listener), Some(cluster)) = (internal, cluster) {
                let private = axum::serve(listener, cluster.router());
                tokio::select! { result = public => result?, result = private => result? }
            } else {
                public.await?;
            }
        }
        Action::Worker {
            listen,
            data_dir,
            config,
            token,
            concurrency,
        } => {
            let config =
                serde_json::from_slice(&fs::read(config)?).context("invalid worker config")?;
            let _lock = lock(&data_dir)?;
            let listener = tokio::net::TcpListener::bind(listen).await?;
            let worker =
                worker::Worker::open(&data_dir.join("worker.sqlite"), config, token).await?;
            let server =
                axum::serve(listener, worker.clone().router()).with_graceful_shutdown(shutdown());
            tokio::select! { result = server => result?, result = worker.run(concurrency.into()) => result? }
        }
        Action::Backup { data_dir, output } => {
            let path = data_dir.join(DB_FILE);
            ensure!(path.is_file(), "data directory has no Scheduler database");
            Database::open(&path)?.backup(&output)?;
        }
        Action::Restore { data_dir, input } => {
            let _lock = lock(&data_dir)?;
            let path = data_dir.join(DB_FILE);
            ensure!(
                !data_dir.join("identity.json").exists(),
                "restore requires a new data directory"
            );
            Database::open(&path)?.restore(&input)?;
        }
    }
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("register SIGTERM");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
