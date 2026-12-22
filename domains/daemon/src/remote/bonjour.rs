//! Optional lightweight LAN Bonjour / mDNS advertisement (`_pie-daemon._tcp`)
//! so Apple clients (`NWBrowser` on iOS / macOS) discover nearby hosts automatically.

use std::process::{Child, Command, Stdio};

/// RAII handle guarding an active Bonjour/Avahi service advertisement process.
pub struct BonjourAdvertisement {
    child: Child,
}

impl BonjourAdvertisement {
    /// Attempts to register `_pie-daemon._tcp` on the local network using the
    /// platform's native responder (`dns-sd` on macOS, `avahi-publish-service` on Linux).
    ///
    /// Returns `None` gracefully if the platform tool is unavailable.
    pub fn start(
        service_name: &str,
        port: u16,
        host_id: &str,
        scheme: &str,
        cert_fingerprint: Option<&str>,
    ) -> Option<Self> {
        let mut txt_records = vec![
            format!("host={host_id}"),
            format!("scheme={scheme}"),
            "v=1".to_owned(),
        ];
        if let Some(pin) = cert_fingerprint {
            txt_records.push(format!("pin={pin}"));
        }

        #[cfg(target_os = "macos")]
        {
            let mut cmd = Command::new("/usr/bin/dns-sd");
            cmd.arg("-R")
                .arg(service_name)
                .arg("_pie-daemon._tcp")
                .arg("local")
                .arg(port.to_string());
            for record in &txt_records {
                cmd.arg(record);
            }
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            cmd.spawn().ok().map(|child| Self { child })
        }

        #[cfg(target_os = "linux")]
        {
            let mut cmd = Command::new("avahi-publish-service");
            cmd.arg(service_name)
                .arg("_pie-daemon._tcp")
                .arg(port.to_string());
            for record in &txt_records {
                cmd.arg(record);
            }
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            cmd.spawn().ok().map(|child| Self { child })
        }

        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            let _ = (service_name, port, txt_records);
            None
        }
    }

    pub fn stop(mut self) {
        self.kill_inner();
    }

    fn kill_inner(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for BonjourAdvertisement {
    fn drop(&mut self) {
        self.kill_inner();
    }
}
