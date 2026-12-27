use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "lanemux",
    version,
    about = "A local OpenAI-compatible gateway with selectable cost modes"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    ///
    /// Run the local OpenAI-compatible gateway in the foreground.
    Serve {
        /// Path to lanemux.toml (defaults to ./lanemux.toml, then ~/.config).
        #[arg(long, short, value_name = "PATH")]
        config: Option<PathBuf>,

        /// Disable prompt compression for this run. Same switch as
        /// `[compression] enabled = false`.
        #[arg(long)]
        no_compression: bool,
    },

    ///
    /// Show a realtime terminal view of the running gateway.
    Dashboard {
        /// Path to lanemux.toml (defaults to ./lanemux.toml, then ~/.config).
        #[arg(long, short, value_name = "PATH")]
        config: Option<PathBuf>,

        /// Refresh interval in milliseconds (defaults to `[dashboard]
        /// interval_ms`, 500).
        #[arg(long, value_name = "MS")]
        interval: Option<u64>,

        /// Decision rows kept in the feed (defaults to `[dashboard] history`,
        /// 50).
        #[arg(long, value_name = "N")]
        history: Option<usize>,

        /// Fetch once, render one frame to stdout and exit; no raw mode and
        /// no alternate screen. Useful for logs, CI and reports.
        #[arg(long, visible_alias = "snapshot")]
        once: bool,

        /// Width for `--once` (defaults to the terminal width, then 120).
        #[arg(long, value_name = "COLS")]
        width: Option<u16>,
    },

    ///
    /// Show the ranked candidate set a mode would route over, and why every
    /// other model is excluded. Reads the running gateway; nothing is
    /// dispatched upstream.
    Models {
        /// Mode or `<mode>-<class>` id (defaults to `auto`).
        #[arg(value_name = "MODEL")]
        model: Option<String>,

        /// Only this provider's candidates and exclusions.
        #[arg(long, value_name = "ID")]
        provider: Option<String>,

        /// Machine-readable output: the `/_system/route` shape, unmodified.
        #[arg(long)]
        json: bool,

        /// Show at most N candidates. Absent by default: nothing is truncated.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,

        /// Config path (defaults to ./lanemux.toml, then ~/.config).
        #[arg(long, short, value_name = "PATH")]
        config: Option<PathBuf>,
    },

    ///
    /// Show this month's spend per mode and provider, and how much is estimated.
    Spend {
        /// State database (defaults to the platform state directory).
        #[arg(long, value_name = "PATH")]
        db: Option<PathBuf>,

        /// Month in `YYYY-MM` form (defaults to the current UTC month).
        #[arg(long, value_name = "YYYY-MM")]
        month: Option<String>,

        /// Machine-readable output.
        #[arg(long)]
        json: bool,

        /// Show per-model attribution (from request records).
        #[arg(long)]
        by_model: bool,
    },

    ///
    /// Detect credentials, verify providers, admit models, write config and
    /// install the gateway service.
    Init {
        /// Non-interactive: use detection and env only, install the service.
        #[arg(long)]
        yes: bool,
        /// Do everything except write, install or start anything.
        #[arg(long)]
        dry_run: bool,
        /// Write config but do not install a background service.
        #[arg(long)]
        no_service: bool,
        /// Skip admission probes.
        #[arg(long)]
        no_probe: bool,
        /// Print the config to stdout and write nothing.
        #[arg(long)]
        print_config: bool,
        /// Restrict detection to these provider ids (comma separated).
        #[arg(long, value_delimiter = ',')]
        providers: Vec<String>,
        /// Permit paid providers as a last resort.
        #[arg(long)]
        allow_paid: bool,
        /// Enable the Copilot direct-credential fallback. This sends the
        /// `gh auth token` credential to the Copilot host with the VS Code
        /// Copilot identity headers; it is a terms-of-service judgement.
        #[arg(long)]
        copilot_direct: bool,
        /// Overwrite config instead of reporting drift.
        #[arg(long)]
        force: bool,
        /// Compression default written to `[compression]`: inherit, off,
        /// caveman or terse. `inherit` keeps the built-in policy.
        #[arg(long, value_enum, value_name = "MODE")]
        compression: Option<InitCompression>,
        /// Config path (defaults to ~/.config/lanemux/lanemux.toml).
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },

    ///
    /// Add a provider preset to the config. No credential is written.
    Providers {
        #[command(subcommand)]
        action: ProvidersAction,
    },

    ///
    /// Explain a broken installation in one page. Exits non-zero if unhealthy.
    Doctor {
        /// Config path (defaults to ~/.config/lanemux/lanemux.toml).
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },

    ///
    /// Print the local client key (`Authorization: Bearer …`).
    Key,

    ///
    /// Probe model capabilities and store admission evidence.
    Admit {
        /// Only this provider id.
        #[arg(long)]
        provider: Option<String>,
        /// Re-probe models that already have evidence.
        #[arg(long)]
        all: bool,
        /// Print results without writing evidence.
        #[arg(long)]
        dry_run: bool,
        /// Config path (defaults to ~/.config/lanemux/lanemux.toml).
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },

    ///
    /// Manage the background service.
    Service {
        #[arg(value_enum)]
        action: ServiceAction,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ServiceAction {
    Uninstall,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum InitCompression {
    Inherit,
    Off,
    Caveman,
    Terse,
}

impl From<InitCompression> for lanemux::setup::CompressionDefault {
    fn from(value: InitCompression) -> Self {
        match value {
            InitCompression::Inherit => Self::Inherit,
            InitCompression::Off => Self::Off,
            InitCompression::Caveman => Self::Caveman,
            InitCompression::Terse => Self::Terse,
        }
    }
}

#[derive(Debug, Subcommand)]
enum ProvidersAction {
    /// Append a credential-free preset block to the config.
    Add {
        /// Preset name, for example `apple`.
        preset: String,
        /// Config path (defaults to ~/.config/lanemux/lanemux.toml).
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    if std::env::args().any(|arg| arg == "--version" || arg == "-V") {
        match option_env!("LANEMUX_GIT_SHA") {
            Some(sha) if !sha.is_empty() => {
                println!("lanemux {} ({sha})", env!("CARGO_PKG_VERSION"));
            }
            _ => println!("lanemux {}", env!("CARGO_PKG_VERSION")),
        }
        return Ok(());
    }
    let cli = Cli::parse();

    match cli.command {
        Command::Serve {
            config,
            no_compression,
        } => {
            let path = lanemux::config::resolve_config_path(config)?;
            lanemux::server::serve(path, no_compression).await?;
        }
        Command::Init {
            yes,
            dry_run,
            no_service,
            no_probe,
            print_config,
            providers,
            allow_paid,
            copilot_direct,
            force,
            compression,
            config,
        } => {
            let env = lanemux::setup::SetupEnv::production();
            let options = lanemux::setup::InitOptions {
                yes,
                dry_run,
                no_service,
                no_probe,
                print_config,
                providers,
                allow_paid,
                copilot_direct,
                force,
                config_path: config,
            };
            let compression = compression
                .map(lanemux::setup::CompressionDefault::from)
                .unwrap_or_default();
            let outcome =
                lanemux::setup::run_init_with_compression(&env, &options, compression).await?;
            if !outcome.healthy {
                std::process::exit(1);
            }
        }
        Command::Providers { action } => match action {
            ProvidersAction::Add { preset, config } => {
                let path =
                    config.unwrap_or_else(|| lanemux::setup::SetupEnv::production().config_path);
                let added = lanemux::setup::add_provider_preset(&path, &preset)?;
                if added {
                    println!("added [providers.{}] to {}", preset, path.display());
                } else {
                    println!(
                        "[providers.{}] already exists in {}",
                        preset,
                        path.display()
                    );
                }
            }
        },
        Command::Doctor { config } => {
            let mut env = lanemux::setup::SetupEnv::production();
            if let Some(path) = config {
                env.config_path = path;
            }
            let report = lanemux::setup::run_doctor(&env).await?;
            println!("lanemux doctor\n");
            for line in &report.lines {
                println!("{line}");
            }
            if !report.healthy {
                std::process::exit(1);
            }
        }
        Command::Key => {
            let env = lanemux::setup::SetupEnv::production();
            match lanemux::setup::load_client_key(&env) {
                Some(key) => println!("{}", key.expose()),
                None => {
                    eprintln!(
                        "no client key found; run `lanemux init --yes` to provision one \
                         (it is stored in {} or the Keychain)",
                        lanemux::setup::client_key_path(&env).display()
                    );
                    std::process::exit(1);
                }
            }
        }
        Command::Admit {
            provider,
            all,
            dry_run,
            config,
        } => {
            let env = lanemux::setup::SetupEnv::production();
            let options = lanemux::setup::AdmitOptions {
                provider,
                all,
                dry_run,
                config_path: config,
            };
            lanemux::setup::run_admit(&env, &options).await?;
        }
        Command::Service { action } => match action {
            ServiceAction::Uninstall => {
                let env = lanemux::setup::SetupEnv::production();
                match lanemux::setup::uninstall_service(&env)? {
                    Some(path) => println!("removed {}", path.display()),
                    None => println!("no service installed"),
                }
            }
        },
        Command::Dashboard {
            config,
            interval,
            history,
            once,
            width,
        } => {
            lanemux::dashboard::run(lanemux::dashboard::DashboardOptions {
                config_path: config,
                interval: interval.map(std::time::Duration::from_millis),
                history,
                once,
                width,
            })
            .await?;
        }
        Command::Models {
            model,
            provider,
            json,
            limit,
            config,
        } => {
            lanemux::models::run(lanemux::models::ModelsOptions {
                config_path: config,
                model,
                provider,
                json,
                limit,
            })
            .await?;
        }
        Command::Spend {
            db,
            month,
            json,
            by_model,
        } => {
            let path = db.unwrap_or_else(lanemux::store::default_db_path);
            let period = month.unwrap_or_else(|| {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_millis() as i64)
                    .unwrap_or(0);
                lanemux::clock::month_period(now)
            });
            print_spend(&path, &period, json, by_model)?;
        }
    }

    Ok(())
}

fn print_spend(
    path: &std::path::Path,
    period: &str,
    json_output: bool,
    by_model: bool,
) -> anyhow::Result<()> {
    if !path.exists() {
        anyhow::bail!(
            "no state database at {}; run `lanemux serve` first",
            path.display()
        );
    }

    let rows = lanemux::store::spend_report(path, period)
        .map_err(|error| anyhow::anyhow!("reading spend from {}: {error}", path.display()))?;
    let (modes, providers) = lanemux::store::rollup(&rows);
    let model_rows = if by_model {
        lanemux::store::spend_by_model_report(path, period).map_err(|error| {
            anyhow::anyhow!("reading per-model spend from {}: {error}", path.display())
        })?
    } else {
        Vec::new()
    };

    if json_output {
        let modes = modes
            .iter()
            .map(|(mode, usd, estimated, requests)| {
                serde_json::json!({
                    "mode": mode,
                    "usd": usd,
                    "estimated_usd": estimated,
                    "requests": requests,
                })
            })
            .collect::<Vec<_>>();
        let providers = providers
            .iter()
            .map(|(provider, usd, estimated, requests)| {
                serde_json::json!({
                    "provider": provider,
                    "usd": usd,
                    "estimated_usd": estimated,
                    "requests": requests,
                })
            })
            .collect::<Vec<_>>();
        let mut out = serde_json::json!({
            "period": period,
            "by_mode": modes,
            "by_provider": providers,
        });
        if by_model {
            let by_model_rows = model_rows
                .iter()
                .map(|row| {
                    serde_json::json!({
                        "mode": row.mode,
                        "provider": row.provider,
                        "model": row.model,
                        "usd": row.usd,
                        "estimated_usd": row.estimated_usd,
                        "requests": row.requests,
                    })
                })
                .collect::<Vec<_>>();
            out["by_model"] = serde_json::Value::Array(by_model_rows);
        }
        println!("{}", out);
        return Ok(());
    }

    if rows.is_empty() && model_rows.is_empty() {
        println!("{period} (UTC): no spend recorded");
        return Ok(());
    }

    println!("{period} (UTC)");
    println!();
    println!(
        "{:<12} {:<20} {:>12} {:>12} {:>10}",
        "mode", "provider", "spend", "estimated", "requests"
    );
    for (mode, usd, estimated, requests) in &modes {
        println!(
            "{:<12} {:<20} {:>12} {:>12} {:>10}",
            mode,
            "(all providers)",
            money(*usd),
            money(*estimated),
            requests
        );
    }
    for (provider, usd, estimated, requests) in &providers {
        println!(
            "{:<12} {:<20} {:>12} {:>12} {:>10}",
            "(all modes)",
            provider,
            money(*usd),
            money(*estimated),
            requests
        );
    }

    if by_model {
        println!();
        println!("by model");
        println!(
            "{:<12} {:<16} {:<34} {:>12} {:>12} {:>10}",
            "mode", "provider", "model", "spend", "estimated", "requests"
        );
        for row in &model_rows {
            println!(
                "{:<12} {:<16} {:<34} {:>12} {:>12} {:>10}",
                row.mode,
                row.provider,
                row.model,
                money(row.usd),
                money(row.estimated_usd),
                row.requests
            );
        }
    }

    let total: f64 = rows.iter().map(|row| row.usd).sum();
    let estimated: f64 = rows.iter().map(|row| row.estimated_usd).sum();
    let requests: u64 = rows.iter().map(|row| row.requests).sum();
    println!();
    println!(
        "total {total}, estimated {estimated} ({:.1}% guesswork), {requests} requests",
        if total > 0.0 {
            estimated / total * 100.0
        } else {
            0.0
        },
        total = money(total),
        estimated = money(estimated),
    );
    Ok(())
}

fn money(value: f64) -> String {
    format!("${value:.6}")
}

fn init_tracing() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("lanemux=info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}
