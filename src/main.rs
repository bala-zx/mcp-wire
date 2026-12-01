use mcp_wire::{WireConfig, forward_stream};
use std::{
    env,
    fs::OpenOptions,
    io::{self, BufReader, BufWriter},
    process::{Command, Stdio},
    thread,
};

fn print_usage() {
    eprintln!(
        "Usage: mcp-wire [--max-bytes N] [--rate N] [--log FILE] -- <mcp-server-cmd> [args...]"
    );
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut config = WireConfig::default();
    let mut log_path = String::from("mcp-wire.audit.log");
    let mut cmd_start = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--" => {
                cmd_start = Some(i + 1);
                break;
            }
            "--max-bytes" if i + 1 < args.len() => {
                config.max_message_bytes = args[i + 1].parse().expect("Invalid --max-bytes");
                i += 2;
            }
            "--rate" if i + 1 < args.len() => {
                let rate: f64 = args[i + 1].parse().expect("Invalid --rate");
                config.refill_rate_per_sec = rate;
                config.burst_capacity = rate * 2.5;
                i += 2;
            }
            "--log" if i + 1 < args.len() => {
                log_path = args[i + 1].clone();
                i += 2;
            }
            "--help" | "-h" => {
                print_usage();
                return;
            }
            _ => {
                eprintln!("Unknown option: {}", args[i]);
                print_usage();
                std::process::exit(2);
            }
        }
    }

    let start_idx = match cmd_start {
        Some(idx) if idx < args.len() => idx,
        _ => {
            print_usage();
            std::process::exit(2);
        }
    };

    let program = &args[start_idx];
    let program_args = &args[start_idx + 1..];

    let mut child = Command::new(program)
        .args(program_args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Failed to spawn target MCP server process");

    let child_stdin = child.stdin.take().expect("Failed to open child stdin");
    let child_stdout = child.stdout.take().expect("Failed to open child stdout");

    let log_file_up = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .expect("Failed to open audit log file");
    let log_file_down = log_file_up
        .try_clone()
        .expect("Failed to clone audit log handle");

    // Thread 1: Client -> MCP Server (Upstream)
    let upstream_handle = thread::spawn(move || {
        let stdin = io::stdin();
        let mut reader = BufReader::new(stdin.lock());
        let mut writer = BufWriter::new(child_stdin);
        let mut logger = BufWriter::new(log_file_up);
        forward_stream(
            &mut reader,
            &mut writer,
            &mut logger,
            "CLIENT->SERVER",
            config,
        )
    });

    // Thread 2: MCP Server -> Client (Downstream)
    let downstream_handle = thread::spawn(move || {
        let mut reader = BufReader::new(child_stdout);
        let stdout = io::stdout();
        let mut writer = BufWriter::new(stdout.lock());
        let mut logger = BufWriter::new(log_file_down);
        forward_stream(
            &mut reader,
            &mut writer,
            &mut logger,
            "SERVER->CLIENT",
            config,
        )
    });

    let up_stats = upstream_handle.join().expect("Upstream thread panicked");
    let down_stats = downstream_handle
        .join()
        .expect("Downstream thread panicked");
    let status = child.wait().expect("Failed waiting on child process");

    eprintln!(
        "mcp-wire exited ({status}): forwarded {} upstream / {} downstream frames (dropped: {})",
        up_stats.frames_forwarded,
        down_stats.frames_forwarded,
        up_stats.frames_dropped + down_stats.frames_dropped
    );
}
