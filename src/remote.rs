use std::process::{Child, Command, Stdio};

use crate::error::{FrsError, Result};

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
) -> Result<Child> {
    if remote_program.trim().is_empty() {
        return Err(FrsError::RemoteProcess(
            "remote program cannot be empty".to_string(),
        ));
    }

    let mut command = Command::new("ssh");
    if ssh_compression {
        command.arg("-C");
    }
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

#[cfg(test)]
mod tests {
    use super::RemoteSpec;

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
}
