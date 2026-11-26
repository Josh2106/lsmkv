//! `lsmkv-cli`: a tiny `redis-cli` look-alike for talking to `lsmkv-server`.

use std::io::{BufRead, IsTerminal, Write};
use std::process::ExitCode;

use lsmkv::server::client::{self, Client, format_command_reply};
use lsmkv::server::resp::{Frame, split_args};

const USAGE: &str = "\
lsmkv-cli - command line client for lsmkv-server (speaks RESP like redis-cli)

USAGE:
    lsmkv-cli [OPTIONS] [COMMAND [ARGS...]]

With a COMMAND, runs it once and prints the reply. Without one, starts an
interactive prompt (or reads commands line by line from a pipe).

OPTIONS:
    -h <HOST>     Server host  [default: 127.0.0.1]
    -p <PORT>     Server port  [default: 6379]
    --demo        Run a scripted demo session against the server
    --help        Print this help
";

fn main() -> ExitCode {
    let mut host = "127.0.0.1".to_string();
    let mut port = "6379".to_string();
    let mut demo = false;
    let mut command: Vec<String> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if !command.is_empty() {
            command.push(arg);
            continue;
        }
        match arg.as_str() {
            "-h" => match args.next() {
                Some(h) => host = h,
                None => return usage_error("missing value for -h"),
            },
            "-p" => match args.next() {
                Some(p) => port = p,
                None => return usage_error("missing value for -p"),
            },
            "--demo" => demo = true,
            "--help" => {
                print!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            _ => command.push(arg),
        }
    }

    let addr = format!("{host}:{port}");
    let mut c = match Client::connect(&addr) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Could not connect to lsmkv-server at {addr}: {e}");
            eprintln!("Start one with `lsmkv-server`, or try `lsmkv-server --demo`.");
            return ExitCode::FAILURE;
        }
    };

    let result = if demo {
        client::run_demo(&mut c, &addr, &mut std::io::stdout())
    } else if !command.is_empty() {
        c.command(&command).map(|reply| {
            println!("{}", format_command_reply(command[0].as_bytes(), &reply));
        })
    } else {
        repl(&mut c, &addr)
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn usage_error(msg: &str) -> ExitCode {
    eprintln!("error: {msg}\n\n{USAGE}");
    ExitCode::from(2)
}

fn repl(c: &mut Client, addr: &str) -> std::io::Result<()> {
    let stdin = std::io::stdin();
    let interactive = stdin.is_terminal();
    let mut stdout = std::io::stdout();
    let mut line = String::new();
    loop {
        if interactive {
            write!(stdout, "{addr}> ")?;
            stdout.flush()?;
        }
        line.clear();
        if stdin.lock().read_line(&mut line)? == 0 {
            return Ok(());
        }
        let Some(words) = split_args(line.trim().as_bytes()) else {
            println!("Invalid argument(s): unbalanced quotes");
            continue;
        };
        if words.is_empty() {
            continue;
        }
        if words[0].eq_ignore_ascii_case(b"exit") {
            return Ok(());
        }
        let reply = c.command(&words)?;
        println!("{}", format_command_reply(&words[0], &reply));
        if words[0].eq_ignore_ascii_case(b"quit") && reply == Frame::ok() {
            return Ok(());
        }
    }
}
