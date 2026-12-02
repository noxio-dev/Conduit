use std::fs::OpenOptions;
use std::io;
use std::process::{Command, Stdio};

use crate::config;
use crate::control::Role;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let config = config::load().map_err(io::Error::other)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "no configuration found; open Conduit to configure it",
        )
    })?;

    match config.role {
        Role::Server => crate::server::run().await,
        Role::Client => {
            let server_addr = config.server_addr.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "client configuration is missing the server address",
                )
            })?;

            crate::client::run(&server_addr).await
        }
    }
}

/// Starts a detached daemon process. The daemon reads the configuration itself.
pub fn spawn_background() -> io::Result<()> {
    let exe = std::env::current_exe()?;
    let log_path = config::log_path();

    if let Some(parent) = log_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;

    let mut command = Command::new(exe);
    command
        .arg("--daemon")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log));

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;

        // Detach the daemon from the GUI's session so it keeps running after
        // the window (or the terminal that launched it) is closed.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }

                Ok(())
            });
        }
    }

    command.spawn()?;

    Ok(())
}
