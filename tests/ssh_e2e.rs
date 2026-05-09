#![cfg(unix)]

use std::fs;
use std::process::Command;

use fast_remote_sync::remote::RemoteSpec;
use tempfile::tempdir;

#[test]
fn ssh_push_e2e_when_configured() {
    let Ok(destination) = std::env::var("FRS_E2E_DEST") else {
        eprintln!("skipping SSH e2e test; set FRS_E2E_DEST to [user@]host:/disposable/path");
        return;
    };

    let remote = RemoteSpec::parse(&destination).unwrap();
    let ssh_control = std::env::var("FRS_E2E_SSH_CONTROL").ok();
    let frs = env!("CARGO_BIN_EXE_frs");
    let source = tempdir().unwrap();
    fs::create_dir(source.path().join("nested")).unwrap();
    fs::write(source.path().join("nested/app.txt"), b"hello over ssh\n").unwrap();

    let mut command = Command::new(frs);
    command
        .arg("push")
        .arg(source.path())
        .arg(&destination)
        .arg("--delete")
        .arg("--checksum");

    if let Ok(remote_program) = std::env::var("FRS_E2E_REMOTE_PROGRAM") {
        command.arg("--remote-program").arg(remote_program);
    }
    if let Some(control_path) = &ssh_control {
        command
            .arg("--ssh-control-path")
            .arg(control_path)
            .arg("--ssh-control-persist")
            .arg("60s");
    }

    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "frs push failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let remote_file = format!("{}/nested/app.txt", remote.path.trim_end_matches('/'));
    let mut verify = Command::new("ssh");
    if let Some(control_path) = &ssh_control {
        verify
            .arg("-o")
            .arg("ControlMaster=auto")
            .arg("-o")
            .arg("ControlPersist=60s")
            .arg("-S")
            .arg(control_path);
    }
    let verify_output = verify
        .arg(&remote.host)
        .arg(format!("cat -- {}", shell_quote(&remote_file)))
        .output()
        .unwrap();
    assert!(
        verify_output.status.success(),
        "remote verification failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&verify_output.stdout),
        String::from_utf8_lossy(&verify_output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&verify_output.stdout),
        "hello over ssh\n"
    );
}

fn shell_quote(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    format!("'{}'", value.replace('\'', "'\\''"))
}
