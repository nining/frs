use std::path::Path;
use std::process::{Child, Command, Stdio};

use crate::error::{FrsError, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SshControl {
    pub path: String,
    pub persist: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteSpec {
    pub host: String,
    pub path: String,
}

impl RemoteSpec {
    pub fn parse(input: &str) -> Result<Self> {
        if input.starts_with('[') {
            return parse_bracketed_host(input);
        }

        let Some((host, path)) = input.split_once(':') else {
            return Err(FrsError::InvalidRemoteSpec(input.to_string()));
        };
        validate_remote_parts(input, host, path)
    }
}

fn parse_bracketed_host(input: &str) -> Result<RemoteSpec> {
    let Some(close) = input.find(']') else {
        return Err(FrsError::InvalidRemoteSpec(input.to_string()));
    };
    let host = &input[..=close];
    let rest = &input[close + 1..];
    let Some(path) = rest.strip_prefix(':') else {
        return Err(FrsError::InvalidRemoteSpec(input.to_string()));
    };
    validate_remote_parts(input, host, path)
}

fn validate_remote_parts(input: &str, host: &str, path: &str) -> Result<RemoteSpec> {
    if host.trim().is_empty() || path.trim().is_empty() {
        return Err(FrsError::InvalidRemoteSpec(input.to_string()));
    }
    Ok(RemoteSpec {
        host: host.to_string(),
        path: path.to_string(),
    })
}

pub fn spawn_server(
    remote: &RemoteSpec,
    remote_program: &str,
    ssh_args: &[String],
    ssh_compression: bool,
    ssh_control: Option<&SshControl>,
) -> Result<Child> {
    if remote_program.trim().is_empty() {
        return Err(FrsError::RemoteProcess(
            "remote program cannot be empty".to_string(),
        ));
    }

    let mut command = Command::new("ssh");
    command.args(ssh_performance_args(ssh_compression, ssh_control)?);
    command.args(ssh_args);
    command
        .arg(&remote.host)
        .arg(remote_program)
        .arg("server")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());

    command
        .spawn()
        .map_err(|err| FrsError::io(format!("spawn ssh to {}", remote.host), err))
}

pub fn install_remote_binary(
    local_bin: &Path,
    remote: &RemoteSpec,
    ssh_args: &[String],
) -> Result<()> {
    if !local_bin.is_file() {
        return Err(FrsError::RemoteProcess(format!(
            "local binary does not exist: {}",
            local_bin.display()
        )));
    }

    let remote_target = format!("{}:{}", remote.host, remote.path);
    let scp_status = Command::new("scp")
        .args(ssh_args)
        .arg(local_bin)
        .arg(&remote_target)
        .status()
        .map_err(|err| FrsError::io(format!("spawn scp to {}", remote.host), err))?;
    if !scp_status.success() {
        return Err(FrsError::RemoteProcess(format!(
            "scp exited with status {scp_status}"
        )));
    }

    let chmod_status = Command::new("ssh")
        .args(ssh_args)
        .arg(&remote.host)
        .arg("chmod")
        .arg("755")
        .arg(&remote.path)
        .status()
        .map_err(|err| FrsError::io(format!("spawn ssh chmod on {}", remote.host), err))?;
    if !chmod_status.success() {
        return Err(FrsError::RemoteProcess(format!(
            "remote chmod exited with status {chmod_status}"
        )));
    }

    Ok(())
}

fn ssh_performance_args(
    ssh_compression: bool,
    ssh_control: Option<&SshControl>,
) -> Result<Vec<String>> {
    let mut args = Vec::new();
    if ssh_compression {
        args.push("-C".to_string());
    }
    if let Some(control) = ssh_control {
        if control.path.trim().is_empty() {
            return Err(FrsError::RemoteProcess(
                "ssh control path cannot be empty".to_string(),
            ));
        }
        if control.persist.trim().is_empty() {
            return Err(FrsError::RemoteProcess(
                "ssh control persist cannot be empty".to_string(),
            ));
        }
        args.extend([
            "-o".to_string(),
            "ControlMaster=auto".to_string(),
            "-o".to_string(),
            format!("ControlPersist={}", control.persist),
            "-S".to_string(),
            control.path.clone(),
        ]);
    }
    Ok(args)
}

#[cfg(test)]
mod tests {
    use super::{ssh_performance_args, RemoteSpec, SshControl};

    #[test]
    fn parses_standard_remote() {
        let spec = RemoteSpec::parse("deploy@example.com:/srv/app").unwrap();
        assert_eq!(spec.host, "deploy@example.com");
        assert_eq!(spec.path, "/srv/app");
    }

    #[test]
    fn parses_bracketed_ipv6_remote() {
        let spec = RemoteSpec::parse("[2001:db8::1]:/srv/app").unwrap();
        assert_eq!(spec.host, "[2001:db8::1]");
        assert_eq!(spec.path, "/srv/app");
    }

    #[test]
    fn rejects_missing_path() {
        assert!(RemoteSpec::parse("example.com:").is_err());
    }

    #[test]
    fn builds_controlmaster_args() {
        let args = ssh_performance_args(
            true,
            Some(&SshControl {
                path: "~/.ssh/frs-%r@%h:%p".to_string(),
                persist: "5m".to_string(),
            }),
        )
        .unwrap();

        assert_eq!(
            args,
            vec![
                "-C",
                "-o",
                "ControlMaster=auto",
                "-o",
                "ControlPersist=5m",
                "-S",
                "~/.ssh/frs-%r@%h:%p"
            ]
        );
    }

    #[test]
    fn rejects_empty_control_path() {
        assert!(ssh_performance_args(
            false,
            Some(&SshControl {
                path: " ".to_string(),
                persist: "60s".to_string(),
            }),
        )
        .is_err());
    }
}
