//! Optional last hop to an authorized Tarla host. SSH and Mosh own the
//! terminal. The remote CLI still redeems an ordinary scoped WebSocket lease.
use anyhow::{ensure, Context, Result};
use clap::{Args, ValueEnum};
use std::{env, io::IsTerminal, num::NonZeroU16, process::Command};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Transport {
    #[value(alias = "websocket")]
    Ws,
    Ssh,
    Mosh,
}

#[derive(Args)]
pub(super) struct Connection {
    /// Last hop only. ssh/mosh run tarla under the remote login's workspace identity.
    #[arg(long, value_enum, default_value = "ws")]
    transport: Transport,
    /// Trusted [user@]host or SSH alias for ssh/mosh. Pin its host key first.
    #[arg(long)]
    host: Option<String>,
    /// Remote tarlad loopback port (default 7878). Set the SSH port in SSH config.
    #[arg(long, requires = "host")]
    remote_port: Option<NonZeroU16>,
}

// OpenSSH joins remote argv into a command for the login shell. Permit only
// literal identifiers, including when the SSH command is built by Mosh.
fn identifier(s: &str, max: usize) -> bool {
    s.len() <= max
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

fn destination(s: &str) -> bool {
    let host = match s.split_once('@') {
        Some((user, host)) if identifier(user, 128) => host,
        Some(_) => return false,
        None => s,
    };
    identifier(host, 253) || host.parse::<std::net::Ipv6Addr>().is_ok()
}

const SSH_OPTS: &[&str] = &[
    "-a",
    "-x",
    "-oClearAllForwardings=yes",
    "-oStrictHostKeyChecking=yes",
    "-oPermitLocalCommand=no",
    "-oRemoteCommand=none",
];

impl Connection {
    pub(super) fn client(
        &self,
        workspace: &str,
        run: &str,
        interactive: bool,
        via_supervisor: bool,
    ) -> Result<Option<Command>> {
        if self.transport == Transport::Ws {
            ensure!(
                self.host.is_none() && self.remote_port.is_none(),
                "--host and --remote-port require --transport ssh or mosh"
            );
            return Ok(None);
        }
        let dest = self
            .host
            .as_deref()
            .context("--transport ssh and mosh require --host")?;
        ensure!(
            destination(dest),
            "invalid SSH destination; use [user@]host or an SSH alias"
        );
        tarla_workspace::validate_name(workspace)?;
        ensure!(identifier(run, 160), "invalid remote run identifier");
        let mut cmd = match self.transport {
            Transport::Ssh => {
                let mut ssh = Command::new("ssh");
                ssh.args(SSH_OPTS).args(["-e", "none"]);
                if interactive {
                    ssh.arg("-t");
                } else {
                    ssh.args(["-n", "-T"]);
                }
                ssh
            }
            Transport::Mosh => {
                let mut mosh = Command::new("mosh");
                mosh.arg("--no-ssh-pty")
                    .arg(format!("--ssh=ssh {}", SSH_OPTS.join(" ")));
                if !interactive {
                    mosh.arg("--predict=never");
                }
                mosh
            }
            Transport::Ws => unreachable!(),
        };
        let port = self.remote_port.map_or(7878, NonZeroU16::get);
        cmd.args(["--", dest, "tarla", "--workspace", workspace, "--url"])
            .arg(format!("http://127.0.0.1:{port}"))
            .args(["attach", run]);
        if interactive {
            cmd.arg("--interactive");
        }
        if via_supervisor {
            cmd.arg("--via-supervisor");
        }
        Ok(Some(cmd))
    }
}

pub(super) fn run(mut cmd: Command) -> Result<()> {
    ensure!(
        env::var_os("TARLA_CTL_ROLE").is_none_or(|r| r == "master")
            && !env::var("TARLA_TOKEN").is_ok_and(|t| t.starts_with("ctl2.")),
        "scoped agents cannot switch to a remote login"
    );
    let program = cmd.get_program().to_string_lossy().into_owned();
    if program == "mosh" || cmd.get_args().any(|a| a == "--interactive") {
        ensure!(
            std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
            "Mosh and interactive SSH require a terminal"
        );
    }
    // Do not expose workspace tokens, pair keys or mission data to either
    // transport, even with a broad SendEnv in the user's SSH config.
    for (key, _) in env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("TARLA_")
        {
            cmd.env_remove(key);
        }
    }
    cmd.env_remove("MOSH_KEY");
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        Err(cmd.exec()).with_context(|| {
            format!("cannot start {program}; check that it is installed and on PATH")
        })
    }
    #[cfg(not(unix))]
    {
        let status = cmd.status().with_context(|| {
            format!("cannot start {program}; check that it is installed and on PATH")
        })?;
        ensure!(status.success(), "{program} exited with {status}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Command as Operation};
    use clap::Parser;

    fn parse(args: &[&str]) -> Result<Option<Command>> {
        let cli = Cli::try_parse_from(
            ["tarla", "--workspace", "work", "attach", "job-1"]
                .iter()
                .chain(args),
        )?;
        let Operation::Attach {
            id,
            interactive,
            via_supervisor,
            connection,
        } = cli.command
        else {
            unreachable!()
        };
        connection.client(&cli.workspace, &id, interactive, via_supervisor)
    }

    #[test]
    fn native_default_never_launches_or_ignores_a_destination() -> Result<()> {
        assert!(parse(&[])?.is_none());
        assert!(parse(&[
            "--transport",
            "websocket",
            "--interactive",
            "--via-supervisor"
        ])?
        .is_none());
        assert!(parse(&["--host", "lab"]).is_err());
        assert!(parse(&["--transport", "ssh"]).is_err());
        assert!(parse(&["--transport", "mosh", "--host", "lab", "--remote-port", "0"]).is_err());
        Ok(())
    }

    #[test]
    fn remote_attach_is_fixed_scoped_and_explicit() -> Result<()> {
        for transport in ["ssh", "mosh"] {
            for interactive in [false, true] {
                let mut args = vec!["--transport", transport, "--host", "user@lab"];
                if interactive {
                    args.extend(["--interactive", "--via-supervisor", "--remote-port", "9800"]);
                }
                let cmd = parse(&args)?.unwrap();
                assert_eq!(cmd.get_program(), transport);
                let argv: Vec<_> = cmd.get_args().map(|a| a.to_str().unwrap()).collect();
                let sep = argv.iter().position(|a| *a == "--").unwrap();
                let mut expected = vec![
                    "user@lab",
                    "tarla",
                    "--workspace",
                    "work",
                    "--url",
                    if interactive {
                        "http://127.0.0.1:9800"
                    } else {
                        "http://127.0.0.1:7878"
                    },
                    "attach",
                    "job-1",
                ];
                if interactive {
                    expected.extend(["--interactive", "--via-supervisor"]);
                }
                assert_eq!(argv[sep + 1..], expected);
                assert!(argv[..sep]
                    .iter()
                    .any(|a| a.contains("StrictHostKeyChecking=yes")));
                if transport == "ssh" {
                    assert_eq!(argv.contains(&"-t"), interactive);
                    assert_eq!(argv.contains(&"-n"), !interactive);
                } else {
                    assert_eq!(argv.contains(&"--predict=never"), !interactive);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn remote_arguments_cannot_be_options_or_shell_expressions() {
        for host in ["alice@lab-1", "192.0.2.3", "user@2001:db8::1"] {
            assert!(destination(host));
        }
        for invalid in [
            "", "-p22", "a@-flag", "a@u@x", "a b", "a\nx", "a;id", "a|b", "x/y", "x$(date)",
            "x'quote", "x%h", "a@",
        ] {
            assert!(!destination(invalid));
            let conn = Connection {
                transport: Transport::Ssh,
                host: Some("lab".into()),
                remote_port: None,
            };
            assert!(conn.client(invalid, "job", false, false).is_err());
            assert!(conn.client("work", invalid, false, false).is_err());
        }
    }
}
