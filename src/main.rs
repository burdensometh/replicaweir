mod command;

use replicaweir::{Error, Result};

fn main() {
    if let Err(error) = run() {
        eprintln!("{}: {error}", error.code());
        let code = match error {
            Error::Invalid(_) => 2,
            Error::Fault(_) => 75,
            _ => 1,
        };
        std::process::exit(code);
    }
}

fn run() -> Result<()> {
    let values = std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|_| Error::Invalid("argument is not UTF-8".into()))
        })
        .collect::<Result<Vec<_>>>()?;
    command::dispatch(&values)
}
