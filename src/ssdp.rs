//! SSDP advertiser/responder for one or more UPnP MediaRenderers.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use socket2::{Domain, Protocol, Socket, Type};

use crate::xml::{AVT, CM, DEVICE, RC, SERVER};

const MULTICAST: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);

/// SIGTERM/SIGINT 置位，由 run() 主循环负责发 ssdp:byebye 后退出。
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn on_shutdown_signal(_sig: libc::c_int) {
    // 信号处理里只置位原子量，不做任何 IO
    SHUTDOWN.store(true, Ordering::SeqCst);
}

#[derive(Clone, Debug)]
pub struct SsdpDevice {
    pub udn: String,
    pub http_port: u16,
}

pub fn run(lan_ip: Ipv4Addr, devices: Vec<SsdpDevice>) -> Result<()> {
    if devices.is_empty() {
        return Ok(());
    }
    let sock = bind(lan_ip).context("SSDP bind 1900 failed")?;
    unsafe {
        let handler = on_shutdown_signal as *const () as libc::sighandler_t;
        libc::signal(libc::SIGTERM, handler);
        libc::signal(libc::SIGINT, handler);
    }
    let mut buf = [0u8; 4096];
    let mut last_notify = Instant::now() - Duration::from_secs(60);
    loop {
        if SHUTDOWN.load(Ordering::SeqCst) {
            // 退出前撤回广告，否则控制端要等 cache max-age 过期才看不到设备
            for d in &devices {
                notify_all(&sock, lan_ip, d, "ssdp:byebye");
            }
            log::info!("sent ssdp:byebye, exiting");
            return Ok(());
        }
        if last_notify.elapsed() >= Duration::from_secs(20) {
            for d in &devices {
                notify_all(&sock, lan_ip, d, "ssdp:alive");
            }
            last_notify = Instant::now();
        }
        match sock.recv_from(&mut buf) {
            Ok((n, src)) => {
                let text = String::from_utf8_lossy(&buf[..n]);
                if text.starts_with("M-SEARCH") && text.to_ascii_lowercase().contains("ssdp:discover") {
                    if let Some(st) = header(&text, "st") {
                        for d in &devices {
                            respond(&sock, src, lan_ip, d, &st);
                        }
                    }
                }
            }
            Err(e) => match e.kind() {
                std::io::ErrorKind::WouldBlock
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::Interrupted => {}
                _ => log::warn!("SSDP recv error: {e}"),
            },
        }
    }
}

fn bind(lan_ip: Ipv4Addr) -> std::io::Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    sock.bind(&SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 1900).into())?;
    sock.join_multicast_v4(&MULTICAST, &lan_ip)?;
    sock.set_multicast_ttl_v4(4)?;
    sock.set_read_timeout(Some(Duration::from_secs(1)))?;
    Ok(sock.into())
}

fn header(text: &str, name: &str) -> Option<String> {
    for line in text.lines() {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case(name) {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}

fn all_targets(udn: &str) -> Vec<String> {
    vec![
        "upnp:rootdevice".to_string(),
        format!("uuid:{udn}"),
        DEVICE.to_string(),
        AVT.to_string(),
        RC.to_string(),
        CM.to_string(),
    ]
}

fn respond(sock: &UdpSocket, src: SocketAddr, lan_ip: Ipv4Addr, d: &SsdpDevice, st: &str) {
    let st = st.trim();
    let matched: Vec<String> = if st == "ssdp:all" {
        all_targets(&d.udn)
    } else {
        all_targets(&d.udn).into_iter().filter(|t| t == st).collect()
    };
    if matched.is_empty() {
        return;
    }
    let location = format!("http://{}:{}/description.xml", lan_ip, d.http_port);
    for target in matched {
        let usn = if target.starts_with("uuid:") {
            target.clone()
        } else {
            format!("uuid:{}::{}", d.udn, target)
        };
        let msg = format!(
            "HTTP/1.1 200 OK\r\n\
             CACHE-CONTROL: max-age=1800\r\n\
             DATE: {}\r\n\
             EXT:\r\n\
             LOCATION: {location}\r\n\
             SERVER: {SERVER}\r\n\
             ST: {target}\r\n\
             USN: {usn}\r\n\
             \r\n",
            httpdate::fmt_http_date(SystemTime::now())
        );
        match sock.send_to(msg.as_bytes(), src) {
            Ok(_) => log::debug!("SSDP respond {} st={target} -> {src}", d.udn),
            Err(e) => log::warn!("SSDP respond failed: {e}"),
        }
    }
}

fn notify_all(sock: &UdpSocket, lan_ip: Ipv4Addr, d: &SsdpDevice, nts: &str) {
    let location = format!("http://{}:{}/description.xml", lan_ip, d.http_port);
    let dest = SocketAddr::V4(SocketAddrV4::new(MULTICAST, 1900));
    for nt in all_targets(&d.udn) {
        let usn = if nt.starts_with("uuid:") {
            nt.clone()
        } else {
            format!("uuid:{}::{}", d.udn, nt)
        };
        let msg = format!(
            "NOTIFY * HTTP/1.1\r\n\
             HOST: 239.255.255.250:1900\r\n\
             CACHE-CONTROL: max-age=1800\r\n\
             LOCATION: {location}\r\n\
             NT: {nt}\r\n\
             NTS: {nts}\r\n\
             SERVER: {SERVER}\r\n\
             USN: {usn}\r\n\
             \r\n"
        );
        let _ = sock.send_to(msg.as_bytes(), dest);
    }
}
