use clap::{Parser, Subcommand};
use log::LevelFilter;
use std::{net::SocketAddr, process::exit};
use kvs::{KvsClient, KvsError, Result};
use tokio::runtime::Runtime;

#[derive(Debug, Parser)]
#[command(
    name = "kvs-client",
    version = env!("CARGO_PKG_VERSION"),
    author = env!("CARGO_PKG_AUTHORS"),
    about = env!("CARGO_PKG_DESCRIPTION"),
    disable_help_subcommand = true,
    subcommand_required = true,
    propagate_version = false
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

const DEFAULT_ADDR: &str = "127.0.0.1:4000";

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Set the value of a string key to a string
    Set {
        #[arg(help = "A string key")]
        key: String,
        #[arg(help = "The string value of the key")]
        value: String,
        #[arg(long, default_value = DEFAULT_ADDR)]
        addr: String,
    },
    /// Get the string value of a given string key
    Get {
        #[arg(help = "A string key")]
        key: String,
        #[arg(long, default_value = DEFAULT_ADDR)]
        addr: String,
    },
    /// Remove a given key
    Rm {
        #[arg(help = "A string key")]
        key: String,
        #[arg(long, default_value = DEFAULT_ADDR)]
        addr: String,
    },
    Compact {
        #[arg(long, default_value = DEFAULT_ADDR)]
        addr: String,
    }
}

fn main() -> Result<()> {
    let rt = Runtime::new()?;
    rt.block_on(async { 
        env_logger::builder().filter_level(LevelFilter::Info).init();
        let cli = Cli::parse();

        match cli.cmd {
            Cmd::Set { key, value, addr } => {
                let addr: SocketAddr = addr.parse()?;
                let client = KvsClient::connect(addr).await?;
                client.set(key, value).await?;
            },
            Cmd::Get { key, addr } => {
                let addr: SocketAddr = addr.parse()?;
                let client = KvsClient::connect(addr).await?;
                if let Some(value) = client.get(key).await? {
                    println!("{}", value);
                } else {
                    println!("Key not found");
                }
            },
            Cmd::Rm { key, addr } => {
                let addr: SocketAddr = addr.parse()?;
                let client = KvsClient::connect(addr).await?;
                match client.remove(key).await {
                    Ok(()) => {}
                    Err(KvsError::KeyNotFound) => {
                        eprintln!("Key not found");
                        exit(1);
                    }
                    Err(e) => return Err(e),
                }
            },
            Cmd::Compact { addr } => {
                let addr: SocketAddr = addr.parse()?;
                let keys: Vec<String> = (0..10000).map(|i| format!("fixed_key_{:06}", i)).collect();
                for k in &keys {
                    let client = KvsClient::connect(addr).await?;
                    if let Err(e) = client.set(k.clone(), "abcdefghijklmnopqrstuvwxyz0123456789".to_string()).await {
                        eprintln!("write set failed: {}", e);
                    }
                }
            }
        };
        Ok(())
    })
}
