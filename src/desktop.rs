use std::{
    env,
    ffi::OsString,
    net::SocketAddr,
    process::{Command, Stdio},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DesktopMode {
    Browser,
    NoOpen,
}

pub fn mode(args: &[OsString]) -> Option<DesktopMode> {
    match args {
        [command] if command == "desktop" => Some(DesktopMode::Browser),
        [command, flag] if command == "desktop" && flag == "--no-open" => Some(DesktopMode::NoOpen),
        _ => None,
    }
}

pub fn validate(addr: SocketAddr) -> Result<(), String> {
    if !addr.ip().is_loopback() {
        return Err("desktop mode requires a loopback listen address".into());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn browser(url: &str) -> Option<Command> {
    let mut command = Command::new("open");
    command.arg(url);
    Some(command)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn browser(url: &str) -> Option<Command> {
    let mut command = Command::new("xdg-open");
    command.arg(url);
    Some(command)
}

#[cfg(windows)]
fn browser(url: &str) -> Option<Command> {
    let mut command = Command::new("rundll32");
    command.arg("url.dll,FileProtocolHandler").arg(url);
    Some(command)
}

#[cfg(not(any(unix, windows)))]
fn browser(_: &str) -> Option<Command> {
    None
}

pub fn launch(mode: DesktopMode, addr: SocketAddr) {
    let url = format!("http://{addr}/portal");
    println!("{url}");
    if mode == DesktopMode::NoOpen {
        return;
    }
    let Some(mut command) = browser(&url) else {
        tracing::warn!(event = "desktop_browser_unavailable");
        return;
    };
    command
        .env_clear()
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for name in [
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LANGUAGE",
        "DISPLAY",
        "WAYLAND_DISPLAY",
        "XDG_RUNTIME_DIR",
        "XDG_CURRENT_DESKTOP",
        "DBUS_SESSION_BUS_ADDRESS",
        "SystemRoot",
        "WINDIR",
        "USERPROFILE",
        "LOCALAPPDATA",
        "APPDATA",
        "TEMP",
        "TMP",
        "TMPDIR",
    ] {
        if let Some(value) = env::var_os(name) {
            command.env(name, value);
        }
    }
    match command.spawn() {
        Ok(mut child) => {
            let result = std::thread::Builder::new()
                .name("desktop-browser".into())
                .spawn(move || {
                    if !child.wait().is_ok_and(|status| status.success()) {
                        tracing::warn!(event = "desktop_browser_failed");
                    }
                });
            if result.is_err() {
                tracing::warn!(event = "desktop_browser_wait_unavailable");
            }
        }
        Err(_) => tracing::warn!(event = "desktop_browser_unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accepts_only_exact_desktop_arguments_and_loopback() {
        assert_eq!(mode(&["desktop".into()]), Some(DesktopMode::Browser));
        assert_eq!(
            mode(&["desktop".into(), "--no-open".into()]),
            Some(DesktopMode::NoOpen)
        );
        assert_eq!(mode(&["desktop".into(), "--unknown".into()]), None);
        assert_eq!(
            mode(&["desktop".into(), "--no-open".into(), "extra".into()]),
            None
        );
        assert!(validate("127.0.0.1:0".parse().unwrap()).is_ok());
        assert!(validate("[::1]:8000".parse().unwrap()).is_ok());
        assert!(validate("0.0.0.0:8000".parse().unwrap()).is_err());
    }
}
