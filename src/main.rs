use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use fast_remote_sync::model::CompressionMode;
use fast_remote_sync::remote::{install_remote_binary, RemoteSpec};
use fast_remote_sync::sender::{push, PushConfig};

#[derive(Debug, Parser)]
#[command(name = "frs")]
#[command(about = "Fast rsync-style directory push over SSH")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Push a local directory's contents to [user@]host:/path.
    Push(PushArgs),
    /// Upload this frs binary to a remote host path and mark it executable.
    InstallRemote(InstallRemoteArgs),
    /// Internal receiver command used by the local sender over SSH.
    #[command(hide = true)]
    Server,
}

#[derive(Debug, Args)]
struct PushArgs {
    /// Local source directory whose contents will be synced.
    source: PathBuf,

    /// Remote destination in [user@]host:/path form.
    destination: String,

    /// Delete remote files that are not present in the source manifest.
    #[arg(long)]
    delete: bool,

    /// Show the transfer plan without changing the remote filesystem.
    #[arg(short = 'n', long)]
    dry_run: bool,

    /// Compare file checksums instead of relying on size and mtime.
    #[arg(short = 'c', long)]
    checksum: bool,

    /// Exclude a path pattern. Basename patterns match at any depth.
    #[arg(long = "exclude")]
    excludes: Vec<String>,

    /// Do not preserve file and directory mtimes.
    #[arg(long)]
    no_preserve_times: bool,

    /// Do not preserve Unix permission bits.
    #[arg(long)]
    no_preserve_mode: bool,

    /// Disable the local and remote metadata cache databases.
    #[arg(long)]
    no_cache: bool,

    /// Local metadata cache database path. Defaults to SOURCE/.frs-cache/frs.db.
    #[arg(long)]
    cache_db: Option<PathBuf>,

    /// Remote metadata cache database path. Defaults to DEST/.frs-cache/frs.db.
    #[arg(long)]
    remote_cache_db: Option<String>,

    /// Maximum file size packed into small-file bundle frames.
    #[arg(long, default_value_t = 64 * 1024)]
    small_file_threshold: u64,

    /// Payload compression mode for bundled small files.
    #[arg(long, value_enum, default_value_t = CompressionArg::Auto)]
    compression: CompressionArg,

    /// Minimum changed file size eligible for block-delta transfer. Use 0 to disable.
    #[arg(long, default_value_t = 1024 * 1024)]
    delta_threshold: u64,

    /// Block size for receiver signatures used by large-file delta transfer.
    #[arg(long, default_value_t = 64 * 1024)]
    delta_block_size: u64,

    /// Number of prepared transfer frames buffered ahead of the SSH writer.
    #[arg(long, default_value_t = 4)]
    transfer_window: usize,

    /// Number of worker threads used to prepare transfer frames.
    #[arg(long, default_value_t = 2)]
    transfer_workers: usize,

    /// Add -C to the SSH invocation.
    #[arg(long)]
    ssh_compression: bool,

    /// SSH ControlMaster socket path for connection reuse.
    #[arg(long)]
    ssh_control_path: Option<String>,

    /// SSH ControlPersist duration used with --ssh-control-path.
    #[arg(long, default_value = "60s")]
    ssh_control_persist: String,

    /// Extra argument passed directly to ssh. Repeat for multiple arguments.
    #[arg(long = "ssh-arg")]
    ssh_args: Vec<String>,

    /// Receiver binary to execute on the remote host.
    #[arg(long, default_value = "frs")]
    remote_program: String,
}

#[derive(Debug, Args)]
struct InstallRemoteArgs {
    /// Remote install target in [user@]host:/path form.
    destination: String,

    /// Local frs binary to upload. Defaults to the currently running executable.
    #[arg(long)]
    local_bin: Option<PathBuf>,

    /// Extra argument passed directly to both scp and ssh. Repeat for multiple arguments.
    #[arg(long = "ssh-arg")]
    ssh_args: Vec<String>,
}

fn main() {
    if let Err(err) = run() {
        eprintln!("frs: {err}");
        std::process::exit(1);
    }
}

fn run() -> fast_remote_sync::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Push(args) => push(PushConfig {
            source: args.source,
            destination: args.destination,
            excludes: args.excludes,
            delete: args.delete,
            dry_run: args.dry_run,
            checksum: args.checksum,
            preserve_times: !args.no_preserve_times,
            preserve_mode: !args.no_preserve_mode,
            use_cache: !args.no_cache,
            cache_db: args.cache_db,
            remote_cache_db: args.remote_cache_db,
            small_file_threshold: args.small_file_threshold,
            compression: args.compression.into(),
            delta_threshold: args.delta_threshold,
            delta_block_size: args.delta_block_size,
            transfer_window: args.transfer_window,
            transfer_workers: args.transfer_workers,
            ssh_compression: args.ssh_compression,
            ssh_control_path: args.ssh_control_path,
            ssh_control_persist: args.ssh_control_persist,
            ssh_args: args.ssh_args,
            remote_program: args.remote_program,
        }),
        Commands::InstallRemote(args) => {
            let local_bin = match args.local_bin {
                Some(path) => path,
                None => std::env::current_exe().map_err(|err| {
                    fast_remote_sync::FrsError::io("resolve current executable", err)
                })?,
            };
            let remote = RemoteSpec::parse(&args.destination)?;
            install_remote_binary(&local_bin, &remote, &args.ssh_args)
        }
        Commands::Server => fast_remote_sync::receiver::serve_stdio(),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum CompressionArg {
    Off,
    Auto,
    Zstd,
}

impl From<CompressionArg> for CompressionMode {
    fn from(value: CompressionArg) -> Self {
        match value {
            CompressionArg::Off => CompressionMode::Off,
            CompressionArg::Auto => CompressionMode::Auto,
            CompressionArg::Zstd => CompressionMode::Zstd,
        }
    }
}
