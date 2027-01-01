//! `lakeserve install` and `uninstall`: `lakeserve start` as a service of the current user, which
//! runs now and at every login, as a launchd agent on macOS and a systemd user unit on Linux.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cli::StartArgs;
use crate::start::{data_dir, default_database_dir, ensure_password, path_string};

const LABEL: &str = "com.contrastdb.lakeserve";
const UNIT: &str = "lakeserve.service";

pub(crate) fn install(file: Option<&Path>, args: StartArgs) -> Result<(), Box<dyn Error>> {
    let data = service_data_dir(args.data_dir.clone())?;
    // A service whose `start` would refuse the data directory would fail at every login.
    default_database_dir(&data)?;
    std::fs::create_dir_all(&data)?;
    ensure_password(&data, &args)?;
    let mut command = vec![
        path_string(&std::env::current_exe()?)?,
        "start".to_string(),
        "--data-dir".to_string(),
        path_string(&data)?,
        "--address".to_string(),
        args.address.to_string(),
        "--http-address".to_string(),
        args.http_address.to_string(),
        "--pg-address".to_string(),
        args.pg_address.to_string(),
    ];
    for host in &args.http_allowed_host {
        command.extend(["--http-allowed-host".to_string(), host.clone()]);
    }
    for (flag, file) in [
        ("--pg-tls-cert", &args.pg_tls.pg_tls_cert),
        ("--pg-tls-key", &args.pg_tls.pg_tls_key),
    ] {
        if let Some(file) = file {
            command.extend([flag.to_string(), credential_path(flag, file)?]);
        }
    }
    if let Some(file) = file {
        command.extend([
            "--config".to_string(),
            path_string(&std::fs::canonicalize(file)?)?,
        ]);
    }
    let log = path_string(&data.join("lakeserve.log"))?;
    let installed = platform::install(&command, &log)?;
    eprintln!(
        "Lakeserve runs as a service ({}), logging to {log}\n  web UI         http://{}\n  Spark Connect  sc://{}\n  Postgres       postgres://{}/default",
        installed.display(),
        args.http_address,
        args.address,
        args.pg_address
    );
    Ok(())
}

/// The data directory for the service's command, as an absolute path: the service does not start
/// in the current directory (launchd starts it in `/`, systemd in the home directory), where a
/// relative path would name another directory.
fn service_data_dir(dir: Option<PathBuf>) -> Result<PathBuf, Box<dyn Error>> {
    Ok(std::path::absolute(data_dir(dir)?)?)
}

/// The absolute path of a TLS certificate or key for the service's command: symbolic links are
/// kept, not resolved, so that a certificate renewed behind a link, as Certbot's `live/` links
/// are, is the one the service loads when it restarts.
fn credential_path(flag: &str, file: &Path) -> Result<String, Box<dyn Error>> {
    let absolute = std::fs::metadata(file)
        .and_then(|_| std::path::absolute(file))
        .map_err(|e| format!("cannot access {flag}: {}", e.kind()))?;
    absolute
        .into_os_string()
        .into_string()
        .map_err(|_| format!("the path for {flag} is not UTF-8").into())
}

pub(crate) fn uninstall() -> Result<(), Box<dyn Error>> {
    platform::uninstall()?;
    eprintln!("Lakeserve no longer runs as a service; its data is kept");
    Ok(())
}

fn home() -> Result<PathBuf, Box<dyn Error>> {
    Ok(PathBuf::from(
        std::env::var_os("HOME").ok_or("HOME is not set")?,
    ))
}

/// Runs `program` with `args`, failing unless it succeeds.
fn run(program: &str, args: &[&str]) -> Result<(), Box<dyn Error>> {
    let status = Command::new(program).args(args).status()?;
    if !status.success() {
        return Err(format!("{program} {} failed: {status}", args.join(" ")).into());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
mod platform {
    use super::*;

    fn plist() -> Result<PathBuf, Box<dyn Error>> {
        Ok(home()?.join(format!("Library/LaunchAgents/{LABEL}.plist")))
    }

    fn domain() -> String {
        format!("gui/{}", rustix::process::getuid().as_raw())
    }

    pub(super) fn install(command: &[String], log: &str) -> Result<PathBuf, Box<dyn Error>> {
        let plist = plist()?;
        if let Some(dir) = plist.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(&plist, launchd_plist(command, log))?;
        let _ = Command::new("launchctl")
            .args(["bootout", &format!("{}/{LABEL}", domain())])
            .status();
        run(
            "launchctl",
            &["bootstrap", &domain(), &path_string(&plist)?],
        )?;
        Ok(plist)
    }

    pub(super) fn uninstall() -> Result<(), Box<dyn Error>> {
        let plist = plist()?;
        if !plist.exists() {
            return Err("Lakeserve is not installed as a service".into());
        }
        let _ = Command::new("launchctl")
            .args(["bootout", &format!("{}/{LABEL}", domain())])
            .status();
        std::fs::remove_file(plist)?;
        Ok(())
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use super::*;

    fn unit() -> Result<PathBuf, Box<dyn Error>> {
        let config = match std::env::var_os("XDG_CONFIG_HOME") {
            Some(dir) => PathBuf::from(dir),
            None => home()?.join(".config"),
        };
        Ok(config.join("systemd/user").join(UNIT))
    }

    pub(super) fn install(command: &[String], log: &str) -> Result<PathBuf, Box<dyn Error>> {
        let unit = unit()?;
        if let Some(dir) = unit.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(&unit, systemd_unit(command, log))?;
        run("systemctl", &["--user", "daemon-reload"])?;
        run("systemctl", &["--user", "enable", UNIT])?;
        run("systemctl", &["--user", "restart", UNIT])?;
        Ok(unit)
    }

    pub(super) fn uninstall() -> Result<(), Box<dyn Error>> {
        let unit = unit()?;
        if !unit.exists() {
            return Err("Lakeserve is not installed as a service".into());
        }
        run("systemctl", &["--user", "disable", "--now", UNIT])?;
        std::fs::remove_file(unit)?;
        run("systemctl", &["--user", "daemon-reload"])
    }
}

/// A launchd agent that runs `command` at login and again whenever it exits.
#[cfg_attr(all(not(test), not(target_os = "macos")), expect(dead_code))]
fn launchd_plist(command: &[String], log: &str) -> String {
    let escape = |text: &str| {
        text.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    };
    let arguments: String = command
        .iter()
        .map(|argument| format!("    <string>{}</string>\n", escape(argument)))
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LABEL}</string>
  <key>ProgramArguments</key>
  <array>
{arguments}  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>{log}</string>
  <key>StandardErrorPath</key>
  <string>{log}</string>
</dict>
</plist>
"#,
        log = escape(log)
    )
}

/// A systemd user unit that runs `command` at login and again when it fails, its arguments quoted
/// and its `%` specifiers and `$` variables escaped.
#[cfg_attr(all(not(test), target_os = "macos"), expect(dead_code))]
fn systemd_unit(command: &[String], log: &str) -> String {
    let quote = |text: &str| {
        let text = text
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace('$', "$$");
        format!("\"{text}\"")
    };
    let command: Vec<String> = command.iter().map(|argument| quote(argument)).collect();
    format!(
        "[Unit]\nDescription=Lakeserve\n\n[Service]\nExecStart={}\nRestart=on-failure\n\
         StandardOutput=append:{log}\nStandardError=append:{log}\n\n[Install]\n\
         WantedBy=default.target\n",
        command.join(" ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command() -> Vec<String> {
        [
            "/opt/lake serve/lakeserve",
            "start",
            "--data-dir",
            "/home/a&b/<x>\"q\"%$",
        ]
        .map(String::from)
        .to_vec()
    }

    #[test]
    fn the_launchd_agent_escapes_its_arguments() {
        let plist = launchd_plist(&command(), "/tmp/l&g.log");
        assert!(plist.contains("<string>/opt/lake serve/lakeserve</string>"));
        assert!(plist.contains("<string>/home/a&amp;b/&lt;x&gt;\"q\"%$</string>"));
        assert!(plist.contains("<string>/tmp/l&amp;g.log</string>"));
        assert!(plist.contains("<key>KeepAlive</key>"));
    }

    #[test]
    fn the_systemd_unit_quotes_its_arguments() {
        let unit = systemd_unit(&command(), "/tmp/l.log");
        assert!(unit.contains(
            "ExecStart=\"/opt/lake serve/lakeserve\" \"start\" \"--data-dir\" \"/home/a&b/<x>\\\"q\\\"%%$$\"\n"
        ));
        assert!(unit.contains("StandardOutput=append:/tmp/l.log\n"));
        assert!(unit.contains("WantedBy=default.target"));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn a_relative_data_directory_is_made_absolute_for_the_service() {
        let dir = service_data_dir(Some(PathBuf::from("lake/data"))).unwrap();
        assert!(dir.is_absolute());
        assert_eq!(dir, std::env::current_dir().unwrap().join("lake/data"));
        let absolute = PathBuf::from("/srv/lake");
        assert_eq!(service_data_dir(Some(absolute.clone())).unwrap(), absolute);
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn a_certificate_behind_a_symbolic_link_keeps_the_link() {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("archive");
        let live = dir.path().join("live");
        std::fs::create_dir_all(&archive).unwrap();
        std::fs::create_dir_all(&live).unwrap();
        std::fs::write(archive.join("cert1.pem"), "old").unwrap();
        let link = live.join("cert.pem");
        std::os::unix::fs::symlink(archive.join("cert1.pem"), &link).unwrap();
        let flag = "--pg-tls-cert";
        assert_eq!(Path::new(&credential_path(flag, &link).unwrap()), link);
        // A relative path is made absolute, still through the link.
        let relative = credential_path(flag, Path::new(".")).unwrap();
        assert!(Path::new(&relative).is_absolute());
        let error = credential_path(flag, &live.join("missing.pem"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(flag));
        assert!(!error.contains("missing.pem"));
    }
}
