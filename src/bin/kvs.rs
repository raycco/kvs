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
}

fn main() -> Result<()>{
    let mut store = match KvStore::open(current_dir()?) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{}", e);
            exit(1);
        }
    };

    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Set { key, value, } => {
            if let Err(e) = store.set(key, value) {
                println!("{}", e);
                exit(1);
            }
        }
        Cmd::Get { key, } => {
            match store.get(key) {
                Ok(Some(v)) => println!("{}", v),
                Ok(None) => println!("Key not found"),
                Err(_) => todo!(),
            }
            // get 找不到，退出码 0
        }
        Cmd::Rm { key, } => {
            match store.remove(key) {
                Ok(()) => {}
                Err(KvsError::KeyNotFound) => {
                    println!("Key not found");
                    exit(1);
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}
