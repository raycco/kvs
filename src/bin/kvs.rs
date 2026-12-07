use clap::{Parser, Subcommand};
use std::process::exit;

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

fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Set { key: _, value: _ } => {
            eprintln!("unimplemented");
            exit(1);
        }
        Cmd::Get { key: _ } => {
            eprintln!("unimplemented");
            exit(1);
        }
        Cmd::Rm { key: _ } => {
            eprintln!("unimplemented");
            exit(1);
        }
    }
}
