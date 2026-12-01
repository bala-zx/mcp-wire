# mcp-wire

a zero-dependency, high-speed json-rpc 2.0 / model context protocol (mcp) stdio transport proxy written in rust.

## problem
autonomous ai agents communicate with local mcp tool servers over `stdio` pipes. malformed json frames, runaway tool loops flooding thousands of requests per second, or oversized payloads can stall or crash the host agent loop.

## solution
`mcp-wire` wraps any mcp server command (`mcp-wire -- <command>`) and inspects bidirectional `stdio` streams in real time:
- **zero-dependency frame validator:** verifies utf-8 integrity, balanced json structure, and `"jsonrpc": "2.0"` headers without external parsing overhead.
- **payload size guard:** drops frames exceeding configurable byte caps (default `1 mb`) before memory spikes occur.
- **token-bucket rate limiter:** throttles runaway request bursts while preserving normal tool execution speed.
- **microsecond audit telemetry:** logs per-frame inspection latency and dropped packet reasons to an audit file without polluting `stdout`.

## quick start
```bash
# run tests
cargo test

# build release binary
cargo build --release

# wrap any mcp server
./target/release/mcp-wire --max-bytes 524288 --rate 30 -- python3 my_mcp_server.py