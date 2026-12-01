use mcp_wire::{FrameError, WireConfig, forward_stream, validate_jsonrpc_frame};
use std::io::Cursor;

#[test]
fn accepts_valid_jsonrpc_frame() {
    let frame = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;
    assert_eq!(validate_jsonrpc_frame(frame, 1024), Ok(()));
}

#[test]
fn rejects_oversized_payload() {
    let frame = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    assert_eq!(
        validate_jsonrpc_frame(frame, 10),
        Err(FrameError::PayloadTooLarge(frame.len()))
    );
}

#[test]
fn rejects_corrupted_or_non_jsonrpc_frames() {
    let broken_braces = br#"{"jsonrpc":"2.0","id":1"#;
    assert_eq!(
        validate_jsonrpc_frame(broken_braces, 1024),
        Err(FrameError::InvalidJsonStructure)
    );

    let missing_version = br#"{"id":1,"method":"tools/list"}"#;
    assert_eq!(
        validate_jsonrpc_frame(missing_version, 1024),
        Err(FrameError::MissingJsonRpcVersion)
    );
}

#[test]
fn stream_forwards_valid_and_drops_invalid_frames() {
    let input = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}\n",
        "corrupted raw bytes\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\"}\n"
    );

    let mut reader = Cursor::new(input.as_bytes());
    let mut output = Vec::new();
    let mut audit_log = Vec::new();

    let stats = forward_stream(
        &mut reader,
        &mut output,
        &mut audit_log,
        "TEST",
        WireConfig::default(),
    );

    assert_eq!(stats.frames_forwarded, 2);
    assert_eq!(stats.frames_dropped, 1);

    let out_str = String::from_utf8(output).unwrap();
    assert!(out_str.contains("\"id\":1"));
    assert!(out_str.contains("\"id\":2"));
    assert!(!out_str.contains("corrupted"));
}
