//! DLNA MediaRenderer HTTP endpoint (description, SOAP, GENA events).

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tiny_http::{Header, Request, Response, Server};

use crate::device::{Device, Sub, Subs};
use crate::player::{Player, STATE_PAUSED, STATE_PLAYING, STATE_TRANSITIONING};
use crate::xml::{self, AVT, CM, RC};

/// GENA 订阅有效期（与回复的 `TIMEOUT: Second-N` 一致）：过期订阅在下一次
/// 事件通知时清理，避免离网的控制端永久堆积并拖慢事件投递。
const SUB_TIMEOUT: Duration = Duration::from_secs(1800);

#[derive(Clone, Copy)]
enum Kind {
    Avt,
    Rc,
    Cm,
}

pub fn serve(server: Server, device: Arc<Device>) -> Result<()> {
    for request in server.incoming_requests() {
        if let Err(e) = handle(request, &device) {
            log::warn!("request error: {e:#}");
        }
    }
    Ok(())
}

fn handle(request: Request, device: &Arc<Device>) -> Result<()> {
    let method = request.method().as_str().to_string();
    let url = request.url().split('?').next().unwrap_or("").to_string();
    match (method.as_str(), url.as_str()) {
        ("GET", "/description.xml") => {
            reply_xml(request, 200, xml::description(&device.udn, &device.dlna_name))
        }
        ("GET", "/AVTransport/scpd.xml") => reply_xml(request, 200, xml::scpd_avt()),
        ("GET", "/RenderingControl/scpd.xml") => reply_xml(request, 200, xml::scpd_rc()),
        ("GET", "/ConnectionManager/scpd.xml") => reply_xml(request, 200, xml::scpd_cm()),
        ("GET", "/") => reply_html(request, 200, status_page(device)),
        ("POST", "/AVTransport/control") => soap(request, &device.player, AVT),
        ("POST", "/RenderingControl/control") => soap(request, &device.player, RC),
        ("POST", "/ConnectionManager/control") => soap(request, &device.player, CM),
        ("SUBSCRIBE", "/AVTransport/event") => subscribe(request, device, Kind::Avt),
        ("SUBSCRIBE", "/RenderingControl/event") => subscribe(request, device, Kind::Rc),
        ("SUBSCRIBE", "/ConnectionManager/event") => subscribe(request, device, Kind::Cm),
        ("UNSUBSCRIBE", _) => unsubscribe(request, device),
        _ => reply_xml(request, 404, "not found".to_string()),
    }
}

fn list_mut(subs: &mut Subs, kind: Kind) -> &mut Vec<Sub> {
    match kind {
        Kind::Avt => &mut subs.avt,
        Kind::Rc => &mut subs.rc,
        Kind::Cm => &mut subs.cm,
    }
}

fn all_lists_mut(subs: &mut Subs) -> [&mut Vec<Sub>; 3] {
    [&mut subs.avt, &mut subs.rc, &mut subs.cm]
}

fn all_mut(subs: &mut Subs) -> impl Iterator<Item = &mut Sub> {
    all_lists_mut(subs).into_iter().flat_map(|list| list.iter_mut())
}

fn subscribe(request: Request, device: &Arc<Device>, kind: Kind) -> Result<()> {
    let expires = Instant::now() + SUB_TIMEOUT;
    if let Some(sid) = req_header(&request, "SID") {
        // Renewal: 只刷新有效期，SID 不变。
        {
            let mut subs = device.subs.lock().unwrap();
            for sub in all_mut(&mut subs) {
                if sub.sid == sid {
                    sub.expires = expires;
                }
            }
        }
        return reply_subscribe(request, &sid);
    }
    let callback = req_header(&request, "CALLBACK").unwrap_or_default();
    let callback = callback.trim().trim_start_matches('<').trim_end_matches('>').to_string();
    if callback.is_empty() {
        return reply_xml(request, 412, "missing CALLBACK".to_string());
    }
    let sid = format!("uuid:{}", simple_uuid());
    {
        let mut subs = device.subs.lock().unwrap();
        list_mut(&mut subs, kind).push(Sub {
            sid: sid.clone(),
            callback,
            seq: 0,
            expires,
        });
    }
    reply_subscribe(request, &sid)?;

    let dev = device.clone();
    let sid2 = sid.clone();
    std::thread::spawn(move || {
        let body = match kind {
            Kind::Avt => {
                let s = dev.player.snapshot();
                xml::event_propertyset(&xml::last_change_avt(
                    &s.transport,
                    &s.uri,
                    &fmt_time(s.duration),
                    &fmt_time(s.position),
                ))
            }
            Kind::Rc => {
                let s = dev.player.snapshot();
                xml::event_propertyset(&xml::last_change_rc(s.volume, s.mute))
            }
            Kind::Cm => xml::event_propertyset(
                "<Event xmlns=\"urn:schemas-upnp-org:metadata-1-0/CM/\"><InstanceID val=\"0\"/></Event>",
            ),
        };
        send_events(&dev, kind, &body, Some(&sid2));
    });
    Ok(())
}

fn unsubscribe(request: Request, device: &Arc<Device>) -> Result<()> {
    if let Some(sid) = req_header(&request, "SID") {
        let mut subs = device.subs.lock().unwrap();
        for list in all_lists_mut(&mut subs) {
            list.retain(|s| s.sid != sid);
        }
    }
    let resp = Response::empty(200).with_header(make_header("SERVER", xml::SERVER));
    request.respond(resp)?;
    Ok(())
}

fn reply_subscribe(request: Request, sid: &str) -> Result<()> {
    let resp = Response::empty(200)
        .with_header(make_header("SID", sid))
        .with_header(make_header("TIMEOUT", &format!("Second-{}", SUB_TIMEOUT.as_secs())))
        .with_header(make_header("SERVER", xml::SERVER));
    request.respond(resp)?;
    Ok(())
}

/// 收集目标订阅后在**锁外**发送：回调不可达时 connect/read 各 3 s 超时，
/// 持锁发送会拖住其它订阅者的事件投递与新的 SUBSCRIBE。
fn send_events(device: &Device, kind: Kind, body: &str, only_sid: Option<&str>) {
    let now = Instant::now();
    let targets: Vec<(String, String, u32)> = {
        let mut subs = device.subs.lock().unwrap();
        for list in all_lists_mut(&mut subs) {
            list.retain(|s| s.expires > now);
        }
        list_mut(&mut subs, kind)
            .iter_mut()
            // 不用 Option::is_none_or：它要 Rust 1.82，README 承诺 1.80+
            .filter(|s| match only_sid {
                Some(sid) => s.sid == sid,
                None => true,
            })
            .map(|s| {
                let seq = s.seq;
                s.seq = s.seq.wrapping_add(1);
                (s.sid.clone(), s.callback.clone(), seq)
            })
            .collect()
    };
    for (sid, callback, seq) in targets {
        match http_notify(&callback, &sid, seq, body) {
            Ok(()) => log::debug!("GENA notify {callback} seq={seq} ok"),
            Err(e) => log::warn!("GENA notify {callback} failed: {e}"),
        }
    }
}

/// Minimal HTTP/1.1 NOTIFY sender (UPnP callbacks are plain HTTP; avoids
/// environment proxy settings that would break LAN callbacks).
fn http_notify(callback: &str, sid: &str, seq: u32, body: &str) -> Result<()> {
    let rest = callback
        .strip_prefix("http://")
        .ok_or_else(|| anyhow::anyhow!("unsupported callback {callback}"))?;
    let (hostport, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let addr = if hostport.contains(':') {
        hostport.to_string()
    } else {
        format!("{hostport}:80")
    };
    let sockaddr = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow::anyhow!("resolve {addr}"))?;
    let mut stream = TcpStream::connect_timeout(&sockaddr, Duration::from_secs(3))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    let req = format!(
        "NOTIFY {path} HTTP/1.1\r\nHOST: {hostport}\r\nNT: upnp:event\r\nNTS: upnp:propchange\r\nSID: {sid}\r\nSEQ: {seq}\r\nCONTENT-TYPE: text/xml; charset=\"utf-8\"\r\nCONTENT-LENGTH: {}\r\nCONNECTION: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes())?;
    let mut buf = [0u8; 256];
    let _ = stream.read(&mut buf);
    Ok(())
}

pub fn spawn_notifier(device: Arc<Device>) {
    std::thread::spawn(move || {
        let mut last = (String::new(), String::new(), 255u8, false);
        loop {
            std::thread::sleep(Duration::from_millis(500));
            let s = device.player.snapshot();
            if s.transport != last.0 || s.uri != last.1 {
                let body = xml::event_propertyset(&xml::last_change_avt(
                    &s.transport,
                    &s.uri,
                    &fmt_time(s.duration),
                    &fmt_time(s.position),
                ));
                send_events(&device, Kind::Avt, &body, None);
            }
            if s.volume != last.2 || s.mute != last.3 {
                let body = xml::event_propertyset(&xml::last_change_rc(s.volume, s.mute));
                send_events(&device, Kind::Rc, &body, None);
            }
            last = (s.transport, s.uri, s.volume, s.mute);
        }
    });
}

fn soap(mut request: Request, player: &Player, service: &str) -> Result<()> {
    let action = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("SOAPAction"))
        .map(|h| h.value.as_str().trim_matches('"').rsplit('#').next().unwrap_or("").to_string())
        .unwrap_or_default();
    let mut body = String::new();
    request.as_reader().read_to_string(&mut body)?;

    let (status, payload) = dispatch(&action, service, &body, player);
    let mut resp = Response::from_string(payload)
        .with_status_code(status)
        .with_header(make_header("Content-Type", "text/xml; charset=\"utf-8\""))
        .with_header(make_header("SERVER", xml::SERVER));
    if status >= 400 {
        resp = resp.with_header(make_header("EXT", ""));
    }
    request.respond(resp)?;
    Ok(())
}

fn dispatch(action: &str, service: &str, body: &str, player: &Player) -> (u16, String) {
    let snap = player.snapshot();
    if matches!(action, "Play" | "Pause" | "Stop" | "Seek" | "SetAVTransportURI") {
        log::info!("SOAP {service}#{action}");
    }
    let ok = |inner: String| (200, xml::soap(service, action, &inner));
    let empty = || ok(String::new());
    match action {
        "SetAVTransportURI" => {
            let uri = tag(body, "CurrentURI").unwrap_or_default();
            player.set_uri(uri);
            empty()
        }
        "SetNextAVTransportURI" => empty(),
        "Play" => {
            if snap.uri.is_empty() {
                (500, xml::fault(701, "Transition not available"))
            } else {
                match player.try_play() {
                    Ok(()) => empty(),
                    Err(e) => {
                        log::warn!("Play rejected: {e}");
                        (500, xml::fault(705, &format!("Transport is locked: {e}")))
                    }
                }
            }
        }
        "Pause" => {
            player.pause();
            empty()
        }
        "Stop" => {
            player.stop();
            empty()
        }
        "Seek" => {
            // Seek 只在有效媒体且非停止状态下合法；非时间单位（如 TRACK_NR）不支持。
            if !matches!(
                snap.transport.as_str(),
                STATE_PLAYING | STATE_PAUSED | STATE_TRANSITIONING
            ) {
                return (500, xml::fault(701, "Transition not available"));
            }
            let unit = tag(body, "Unit").unwrap_or_default();
            if !unit.is_empty() && unit != "REL_TIME" && unit != "ABS_TIME" {
                return (500, xml::fault(710, "Seek mode not supported"));
            }
            let Some(target) = tag(body, "Target") else {
                return (500, xml::fault(711, "Illegal seek target"));
            };
            let Some(secs) = parse_time(&target) else {
                return (500, xml::fault(711, "Illegal seek target"));
            };
            if let Err(e) = player.seek(secs) {
                log::warn!("Seek rejected: {e}");
                return (500, xml::fault(705, &format!("Transport is locked: {e}")));
            }
            empty()
        }
        "Next" | "Previous" => (500, xml::fault(701, "Transition not available")),
        "SetPlayMode" => empty(),
        "GetTransportInfo" => ok(format!(
            "<CurrentTransportState>{}</CurrentTransportState>\
             <CurrentTransportStatus>OK</CurrentTransportStatus>\
             <CurrentSpeed>1</CurrentSpeed>",
            snap.transport
        )),
        "GetPositionInfo" => ok(format!(
            "<Track>1</Track>\
             <TrackDuration>{}</TrackDuration>\
             <TrackMetaData></TrackMetaData>\
             <TrackURI>{}</TrackURI>\
             <RelTime>{}</RelTime>\
             <AbsTime>{}</AbsTime>\
             <RelCount>2147483647</RelCount>\
             <AbsCount>2147483647</AbsCount>",
            fmt_time(snap.duration),
            xml::escape(&snap.uri),
            fmt_time(snap.position),
            fmt_time(snap.position)
        )),
        "GetMediaInfo" => ok(format!(
            "<NrTracks>1</NrTracks>\
             <MediaDuration>{}</MediaDuration>\
             <CurrentURI>{}</CurrentURI>\
             <CurrentURIMetaData></CurrentURIMetaData>\
             <NextURI></NextURI>\
             <NextURIMetaData></NextURIMetaData>\
             <PlayMedium>NETWORK</PlayMedium>\
             <RecordMedium>NOT_IMPLEMENTED</RecordMedium>\
             <WriteStatus>NOT_IMPLEMENTED</WriteStatus>",
            fmt_time(snap.duration),
            xml::escape(&snap.uri)
        )),
        "GetTransportSettings" => {
            ok("<PlayMode>NORMAL</PlayMode><RecQualityMode>NOT_IMPLEMENTED</RecQualityMode>".to_string())
        }
        "GetDeviceCapabilities" => ok(
            "<PlayMedia>NETWORK</PlayMedia><RecMedia>NOT_IMPLEMENTED</RecMedia>\
             <RecQualityModes>NOT_IMPLEMENTED</RecQualityModes>"
                .to_string(),
        ),
        "GetCurrentTransportActions" => {
            let actions = match snap.transport.as_str() {
                STATE_PLAYING => "Play,Pause,Stop,Seek",
                STATE_PAUSED => "Play,Stop,Seek",
                _ => "Play,Stop",
            };
            ok(format!("<Actions>{actions}</Actions>"))
        }
        "GetVolume" => ok(format!("<CurrentVolume>{}</CurrentVolume>", snap.volume)),
        "SetVolume" => {
            let v = tag(body, "DesiredVolume").and_then(|s| s.parse::<u8>().ok()).unwrap_or(50);
            player.set_volume(v);
            empty()
        }
        "GetMute" => ok(format!("<CurrentMute>{}</CurrentMute>", if snap.mute { 1 } else { 0 })),
        "SetMute" => {
            let m = tag(body, "DesiredMute")
                .map(|s| s == "1" || s.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            player.set_mute(m);
            empty()
        }
        "ListPresets" => ok("<CurrentPresetNameList>FactoryDefaults</CurrentPresetNameList>".to_string()),
        "SelectPreset" => empty(),
        "GetProtocolInfo" => ok(format!(
            "<Source></Source><Sink>{}</Sink>",
            "http-get:*:audio/mpeg:*,http-get:*:audio/mp4:*,http-get:*:audio/aac:*,"
                .to_string()
                + "http-get:*:audio/flac:*,http-get:*:audio/wav:*,http-get:*:audio/x-wav:*,"
                + "http-get:*:audio/ogg:*,http-get:*:application/octet-stream:*"
        )),
        "GetCurrentConnectionIDs" => ok("<ConnectionIDs>0</ConnectionIDs>".to_string()),
        "GetCurrentConnectionInfo" => ok(
            "<RcsID>0</RcsID><AVTransportID>0</AVTransportID><ProtocolInfo></ProtocolInfo>\
             <PeerConnectionManager></PeerConnectionManager><PeerConnectionID>-1</PeerConnectionID>\
             <Direction>Input</Direction><Status>OK</Status>"
                .to_string(),
        ),
        _ => (500, xml::fault(401, "Invalid Action")),
    }
}

fn status_page(device: &Device) -> String {
    let s = device.player.snapshot();
    let name = xml::escape(&device.dlna_name);
    let targets = device.targets.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ");
    format!(
        "<html><head><meta charset=\"utf-8\"><title>{name}</title></head><body>\
         <h1>{name}</h1><p>UDN: uuid:{udn}</p><p>Target: {targets}</p>\
         <p>State: {state}</p><p>URI: {uri}</p><p>Volume: {volume}</p>\
         <p>Position: {position:.1}s / {duration:.1}s</p></body></html>",
        udn = device.udn,
        state = s.transport,
        uri = xml::escape(&s.uri),
        volume = s.volume,
        position = s.position,
        duration = s.duration
    )
}

fn reply_xml(request: Request, status: u16, body: String) -> Result<()> {
    reply(request, status, body, "text/xml; charset=\"utf-8\"")
}

fn reply_html(request: Request, status: u16, body: String) -> Result<()> {
    reply(request, status, body, "text/html; charset=\"utf-8\"")
}

fn reply(request: Request, status: u16, body: String, content_type: &str) -> Result<()> {
    let resp = Response::from_string(body)
        .with_status_code(status)
        .with_header(make_header("Content-Type", content_type))
        .with_header(make_header("SERVER", xml::SERVER));
    request.respond(resp)?;
    Ok(())
}

fn req_header(request: &Request, name: &str) -> Option<String> {
    request
        .headers()
        .iter()
        .find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str().to_string())
}

fn make_header(name: &str, value: &str) -> Header {
    Header::from_bytes(name.as_bytes(), value.as_bytes()).unwrap()
}

fn tag(body: &str, name: &str) -> Option<String> {
    let open = format!("<{name}");
    let close = format!("</{name}>");
    let start_tag = body.find(&open)?;
    let after_open = body[start_tag..].find('>')? + start_tag + 1;
    let end = body[after_open..].find(&close)? + after_open;
    Some(xml::unescape(body[after_open..end].trim()))
}

fn fmt_time(secs: f64) -> String {
    let total = if secs.is_finite() && secs > 0.0 { secs as u64 } else { 0 };
    format!("{:02}:{:02}:{:02}", total / 3600, (total % 3600) / 60, total % 60)
}

fn parse_time(s: &str) -> Option<f64> {
    let s = s.trim();
    if let Ok(v) = s.parse::<f64>() {
        return Some(v);
    }
    let parts: Vec<&str> = s.split(':').collect();
    match parts.len() {
        2 => Some(parts[0].parse::<f64>().ok()? * 60.0 + parts[1].parse::<f64>().ok()?),
        3 => Some(
            parts[0].parse::<f64>().ok()? * 3600.0
                + parts[1].parse::<f64>().ok()? * 60.0
                + parts[2].parse::<f64>().ok()?,
        ),
        _ => None,
    }
}

fn simple_uuid() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let n = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        (n >> 96) as u32,
        (n >> 80) as u16,
        (n >> 64) as u16 & 0x0fff,
        (n >> 48) as u16 & 0x0fff,
        n as u64 & 0xffffffffffff
    )
}
