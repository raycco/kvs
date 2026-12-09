use clap::{Parser, Subcommand};
use std::{env::current_dir, process::exit};
use kvs::{KvStore, KvsError, Result};

#[derive(Debug, Parser)]
#[command(
    name = env!("CARGO_PKG_NAME"),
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

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Set the value of a string key to a string
    Set {
        #[arg(help = "A string key")]
        key: String,
        #[arg(help = "The string value of the key")]
        value: String,
    },
    /// Get the string value of a given string key
    Get {
        #[arg(help = "A string key")]
        key: String,
    },
    /// Remove a given key
    Rm {
        #[arg(help = "A string key")]
        key: String,
    },
    Compact
}

fn main() -> Result<()>{
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Set { key, value, } => {
            let mut store = KvStore::open(current_dir()?)?;
            if let Err(e) = store.set(key, value) {
                println!("{}", e);
                exit(1);
            }
        }
        Cmd::Get { key, } => {
            let mut store = KvStore::open(current_dir()?)?;
            if let Some(value) = store.get(key)? {
                println!("{}", value);
            } else {
                println!("Key not found");
            }
        }
        Cmd::Rm { key, } => {
            let mut store = KvStore::open(current_dir()?)?;
            match store.remove(key) {
                Ok(()) => {}
                Err(KvsError::KeyNotFound) => {
                    println!("Key not found");
                    exit(1);
                }
                Err(e) => return Err(e),
            }
        },
        _ => {
            let mut store = KvStore::open(current_dir()?)?;
            for key_id in 0..1000 {
                let key = format!("key{}", key_id);
                let value = format!("value{}", key_id);
                store.set(key, value)?;
            }
        }
    }
    Ok(())
}
