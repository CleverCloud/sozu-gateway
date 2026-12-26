//! What the binary writes on stdout, run as a container runs it: with stdout
//! on a pipe. An empty `--exposure` stops it right after its first log line,
//! before it opens a port or looks for a cluster.

use std::process::{Command, Output};

fn run(env: &[(&str, &str)], args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_sozu-gw-controller"))
        // The caller's own RUST_LOG, NO_COLOR or SOZU_GW_* must not decide.
        .env_clear()
        .envs(env.iter().copied())
        .args(["--exposure", "[]"])
        .args(args)
        .output()
        .expect("run the controller")
}

/// The log lines of a run that got as far as refusing its empty exposure.
fn log_lines(env: &[(&str, &str)], args: &[&str]) -> Vec<String> {
    let out = run(env, args);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--exposure is empty"), "{stderr}");
    let stdout = String::from_utf8(out.stdout).expect("UTF-8 logs");
    let lines: Vec<String> = stdout.lines().map(str::to_owned).collect();
    assert!(!lines.is_empty(), "nothing logged");
    lines
}

fn assert_json(lines: &[String]) {
    for line in lines {
        let event: serde_json::Value =
            serde_json::from_str(line).unwrap_or_else(|e| panic!("not JSON ({e}): {line}"));
        assert_eq!(event["level"], "INFO", "{line}");
        assert_eq!(event["target"], "sozu_gw_controller", "{line}");
        assert!(event["timestamp"].is_string(), "{line}");
        assert!(event["fields"]["message"].is_string(), "{line}");
    }
    let first: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(
        first["fields"]["message"],
        "starting sozu gateway controller"
    );
    // A structured field is a key of its own, not text inside the message.
    assert!(first["fields"]["args"].is_string(), "{}", lines[0]);
}

#[test]
fn text_is_the_default_and_carries_no_colour_codes_off_a_terminal() {
    for args in [&[][..], &["--log-format", "text"]] {
        let lines = log_lines(&[], args);
        assert!(
            lines[0].contains(" INFO sozu_gw_controller: starting sozu gateway controller"),
            "{}",
            lines[0]
        );
        for line in &lines {
            assert!(!line.contains('\x1b'), "{line:?}");
        }
    }
}

#[test]
fn json_writes_one_object_per_line() {
    assert_json(&log_lines(&[], &["--log-format", "json"]));
    assert_json(&log_lines(&[("SOZU_GW_LOG_FORMAT", "json")], &[]));
}

#[test]
fn an_unknown_format_is_refused_at_startup() {
    let out = run(&[("SOZU_GW_LOG_FORMAT", "yaml")], &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("possible values: text, json"), "{stderr}");
    assert!(out.stdout.is_empty());
}
