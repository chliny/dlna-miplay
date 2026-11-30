//! DLNA renderer state machine + libav (ffmpeg-next) decode/encode -> MiPlay sender.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use ffmpeg_next as ffmpeg;
use ffmpeg::{codec, filter, format, frame, media, ChannelLayout};

use crate::locks::SpeakerLocks;
use cozyting_core::control::SourceIdentity;
use cozyting_core::session::{AuthMode, CapturedAu, CastConfig, CastSession, ChannelSource};

pub const STATE_STOPPED: &str = "STOPPED";
pub const STATE_PLAYING: &str = "PLAYING";
pub const STATE_PAUSED: &str = "PAUSED_PLAYBACK";
pub const STATE_TRANSITIONING: &str = "TRANSITIONING";
pub const STATE_NO_MEDIA: &str = "NO_MEDIA_PRESENT";

pub enum Cmd {
    Play,
    Pause,
    Seek(f64),
    Stop,
    SetVolume(u8),
    SetMute(bool),
}

pub struct Shared {
    pub transport: String,
    pub uri: String,
    pub volume: u8,
    pub mute: bool,
    pub volume_before_mute: u8,
    pub duration_secs: f64,
    pub started: Option<Instant>,
    pub elapsed_before: Duration,
}

impl Shared {
    pub fn position(&self) -> Duration {
        match self.started {
            Some(t) => self.elapsed_before + t.elapsed(),
            None => self.elapsed_before,
        }
    }
}

#[derive(Clone)]
pub struct Player {
    tx: Sender<Cmd>,
    shared: Arc<Mutex<Shared>>,
    targets: Vec<std::net::Ipv4Addr>,
    session_id: String,
    locks: Arc<SpeakerLocks>,
}

impl Player {
    pub fn new(
        targets: Vec<std::net::Ipv4Addr>,
        session_id: String,
        locks: Arc<SpeakerLocks>,
        bitrate: &str,
        realtime: bool,
    ) -> Player {
        let (tx, rx) = channel();
        let shared = Arc::new(Mutex::new(Shared {
            transport: STATE_NO_MEDIA.to_string(),
            uri: String::new(),
            volume: 50,
            mute: false,
            volume_before_mute: 50,
            duration_secs: 0.0,
            started: None,
            elapsed_before: Duration::ZERO,
        }));
        let shared2 = shared.clone();
        let bitrate = bitrate.to_string();
        let targets2 = targets.clone();
        let session2 = session_id.clone();
        let locks2 = locks.clone();
        std::thread::spawn(move || worker(targets2, session2, locks2, &bitrate, realtime, rx, shared2));
        Player { tx, shared, targets, session_id, locks }
    }

    pub fn set_uri(&self, uri: String) {
        log::info!("SetAVTransportURI: {uri}");
        self.shared.lock().unwrap().uri = uri;
    }
    /// Acquire all target speakers atomically, then start playback.
    pub fn try_play(&self) -> Result<(), String> {
        if self.shared.lock().unwrap().uri.is_empty() {
            return Err("no media".to_string());
        }
        self.locks
            .try_acquire(&self.targets, &self.session_id)
            .map_err(|ip| format!("speaker {ip} is already playing another source"))?;
        let _ = self.tx.send(Cmd::Play);
        Ok(())
    }
    pub fn pause(&self) {
        let _ = self.tx.send(Cmd::Pause);
    }
    pub fn seek(&self, secs: f64) -> Result<(), String> {
        self.locks
            .try_acquire(&self.targets, &self.session_id)
            .map_err(|ip| format!("speaker {ip} is already playing another source"))?;
        let _ = self.tx.send(Cmd::Seek(secs));
        Ok(())
    }
    pub fn stop(&self) {
        let _ = self.tx.send(Cmd::Stop);
    }
    pub fn set_volume(&self, v: u8) {
        let _ = self.tx.send(Cmd::SetVolume(v.min(100)));
    }
    pub fn set_mute(&self, m: bool) {
        let _ = self.tx.send(Cmd::SetMute(m));
    }

    pub fn snapshot(&self) -> Snapshot {
        let s = self.shared.lock().unwrap();
        Snapshot {
            transport: s.transport.clone(),
            uri: s.uri.clone(),
            volume: s.volume,
            mute: s.mute,
            duration: s.duration_secs,
            position: s.position().as_secs_f64(),
        }
    }
}

#[derive(Clone)]
pub struct Snapshot {
    pub transport: String,
    pub uri: String,
    pub volume: u8,
    pub mute: bool,
    pub duration: f64,
    pub position: f64,
}

#[derive(Clone)]
struct Flags {
    stop: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    /// 解码线程已结束（自然播完或出错）：worker 据此回收 session 并释放音箱锁。
    ended: Arc<AtomicBool>,
}

fn worker(
    targets: Vec<std::net::Ipv4Addr>,
    session_id: String,
    locks: Arc<SpeakerLocks>,
    bitrate: &str,
    realtime: bool,
    rx: Receiver<Cmd>,
    shared: Arc<Mutex<Shared>>,
) {
    let mut session: Option<CastSession> = None;
    let mut flags: Option<Flags> = None;
    // 当前 session 实际播放的 URI：暂停后只有 URI 未变才 resume，换歌必须重建。
    let mut playing_uri = String::new();

    loop {
        let cmd = match rx.recv_timeout(Duration::from_millis(250)) {
            Ok(cmd) => cmd,
            Err(RecvTimeoutError::Timeout) => {
                // 解码线程结束（播完或出错）：回收 session、释放锁，避免卡在 PLAYING。
                if flags.as_ref().is_some_and(|f| f.ended.load(Ordering::SeqCst)) {
                    log::info!("playback finished: {playing_uri}");
                    stop_current(&mut session, &mut flags, &locks, &session_id, true);
                    playing_uri.clear();
                    let mut sh = shared.lock().unwrap();
                    sh.transport = if sh.uri.is_empty() { STATE_NO_MEDIA } else { STATE_STOPPED }.to_string();
                    sh.started = None;
                    sh.elapsed_before = Duration::ZERO;
                }
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };
        match cmd {
            Cmd::Play => {
                let (paused, uri) = {
                    let s = shared.lock().unwrap();
                    (s.transport == STATE_PAUSED, s.uri.clone())
                };
                if paused && playing_uri == uri {
                    if let Some(f) = flags.as_ref() {
                        f.paused.store(false, Ordering::SeqCst);
                    }
                    if let Some(s) = session.as_ref() {
                        let _ = s.resume();
                    }
                    let mut sh = shared.lock().unwrap();
                    sh.started = Some(Instant::now());
                    sh.transport = STATE_PLAYING.to_string();
                    continue;
                }
                stop_current(&mut session, &mut flags, &locks, &session_id, false);
                playing_uri.clear();
                if uri.is_empty() {
                    shared.lock().unwrap().transport = STATE_NO_MEDIA.to_string();
                    continue;
                }
                {
                    let mut s = shared.lock().unwrap();
                    s.transport = STATE_TRANSITIONING.to_string();
                    s.started = None;
                    s.elapsed_before = Duration::ZERO;
                    s.duration_secs = 0.0;
                }
                match start_cast(&targets, &uri, bitrate, realtime, &shared, 0.0) {
                    Ok((s, f)) => {
                        session = Some(s);
                        flags = Some(f);
                        playing_uri = uri;
                        let mut sh = shared.lock().unwrap();
                        sh.transport = STATE_PLAYING.to_string();
                        sh.started = Some(Instant::now());
                    }
                    Err(e) => {
                        log::error!("cast failed: {e:#}");
                        locks.release(&session_id);
                        let mut sh = shared.lock().unwrap();
                        sh.transport = STATE_STOPPED.to_string();
                        sh.started = None;
                        sh.elapsed_before = Duration::ZERO;
                    }
                }
            }
            Cmd::Pause => {
                if shared.lock().unwrap().transport == STATE_PLAYING {
                    if let Some(f) = flags.as_ref() {
                        f.paused.store(true, Ordering::SeqCst);
                    }
                    if let Some(s) = session.as_ref() {
                        let _ = s.pause();
                    }
                    let mut sh = shared.lock().unwrap();
                    sh.elapsed_before = sh.position();
                    sh.started = None;
                    sh.transport = STATE_PAUSED.to_string();
                }
            }
            Cmd::Seek(secs) => {
                let (uri, was_paused) = {
                    let s = shared.lock().unwrap();
                    (s.uri.clone(), s.transport == STATE_PAUSED)
                };
                if uri.is_empty() {
                    continue;
                }
                let pos = secs.max(0.0);
                stop_current(&mut session, &mut flags, &locks, &session_id, false);
                playing_uri.clear();
                {
                    let mut sh = shared.lock().unwrap();
                    sh.transport = STATE_TRANSITIONING.to_string();
                    sh.elapsed_before = Duration::from_secs_f64(pos);
                    sh.started = None;
                }
                match start_cast(&targets, &uri, bitrate, realtime, &shared, pos) {
                    Ok((s, f)) => {
                        if was_paused {
                            // 暂停中 seek：停在目标位置，不自动开始播放
                            f.paused.store(true, Ordering::SeqCst);
                            let _ = s.pause();
                        }
                        session = Some(s);
                        flags = Some(f);
                        playing_uri = uri;
                        let mut sh = shared.lock().unwrap();
                        sh.transport = if was_paused { STATE_PAUSED } else { STATE_PLAYING }.to_string();
                        sh.started = if was_paused { None } else { Some(Instant::now()) };
                    }
                    Err(e) => {
                        log::error!("seek failed: {e:#}");
                        locks.release(&session_id);
                        let mut sh = shared.lock().unwrap();
                        sh.transport = STATE_STOPPED.to_string();
                        sh.started = None;
                        sh.elapsed_before = Duration::ZERO;
                    }
                }
            }
            Cmd::Stop => {
                stop_current(&mut session, &mut flags, &locks, &session_id, true);
                playing_uri.clear();
                let mut sh = shared.lock().unwrap();
                sh.transport = if sh.uri.is_empty() { STATE_NO_MEDIA } else { STATE_STOPPED }.to_string();
                sh.started = None;
                sh.elapsed_before = Duration::ZERO;
            }
            Cmd::SetVolume(v) => {
                {
                    let mut sh = shared.lock().unwrap();
                    sh.volume = v;
                    sh.mute = false;
                }
                // set_volume 要等音箱 ack（最长 3 s），放在锁外，避免阻塞 snapshot()
                if let Some(s) = session.as_ref() {
                    let _ = s.set_volume(None, v);
                }
            }
            Cmd::SetMute(m) => {
                let target = {
                    let mut sh = shared.lock().unwrap();
                    if m && !sh.mute {
                        sh.volume_before_mute = sh.volume;
                        sh.mute = true;
                        Some(0)
                    } else if !m && sh.mute {
                        sh.mute = false;
                        Some(sh.volume_before_mute)
                    } else {
                        None
                    }
                };
                if let (Some(v), Some(s)) = (target, session.as_ref()) {
                    let _ = s.set_volume(None, v);
                }
            }
        }
    }
    stop_current(&mut session, &mut flags, &locks, &session_id, true);
}

fn stop_current(
    session: &mut Option<CastSession>,
    flags: &mut Option<Flags>,
    locks: &SpeakerLocks,
    owner: &str,
    release: bool,
) {
    if release {
        locks.release(owner);
    }
    if let Some(f) = flags.take() {
        f.stop.store(true, Ordering::SeqCst);
        f.paused.store(false, Ordering::SeqCst);
    }
    if let Some(s) = session.take() {
        s.stop();
    }
}

fn start_cast(
    targets: &[std::net::Ipv4Addr],
    uri: &str,
    bitrate: &str,
    realtime: bool,
    shared: &Arc<Mutex<Shared>>,
    start_pos: f64,
) -> Result<(CastSession, Flags)> {
    let flags = Flags {
        stop: Arc::new(AtomicBool::new(false)),
        paused: Arc::new(AtomicBool::new(false)),
        ended: Arc::new(AtomicBool::new(false)),
    };
    let (tx, rx) = channel::<CapturedAu>();

    let uri2 = uri.to_string();
    let bitrate2 = bitrate.to_string();
    let flags2 = flags.clone();
    let shared2 = shared.clone();
    std::thread::spawn(move || {
        if let Err(e) = transcode(&uri2, &bitrate2, realtime, tx, &flags2, &shared2, start_pos) {
            if !flags2.stop.load(Ordering::SeqCst) {
                log::error!("transcode error: {e:#}");
            }
        }
        flags2.ended.store(true, Ordering::SeqCst);
    });

    // 起播前由控制器设过的音量/静音（静音按音量 0 模拟）必须在新 session 上生效，
    // 否则 DLNA 侧报的音量与音箱实际音量不一致。
    let volume = {
        let s = shared.lock().unwrap();
        if s.mute { 0 } else { s.volume }
    };
    let cfg = CastConfig {
        identity: SourceIdentity {
            source_name: "DLNA-MiPlay Bridge".into(),
            ref_function: "single_room".into(),
        },
        auth: AuthMode::Auto,
        premute: None,
        volume_after_play: None,
        auto_reconnect: false,
        ..Default::default()
    };
    match CastSession::start(targets, Box::new(ChannelSource(rx)), cfg) {
        Ok((s, stats)) => {
            for st in &stats {
                log::info!("receiver: {}", st.to_json());
            }
            // 起播前由控制器设过的音量/静音（静音按音量 0 模拟）在这里补下发。
            // 不用 CastConfig::volume_after_play：那里设不上音量会让整次投送失败，
            // 这里失败只记日志，声音照样放。
            for (ip, r) in s.set_volume(None, volume) {
                if let Err(e) = r {
                    log::warn!("[{ip}] set_volume({volume}) failed: {e}");
                }
            }
            Ok((s, flags))
        }
        Err(e) => {
            flags.stop.store(true, Ordering::SeqCst);
            Err(e.into())
        }
    }
}

fn transcode(
    uri: &str,
    bitrate: &str,
    realtime: bool,
    tx: Sender<CapturedAu>,
    flags: &Flags,
    shared: &Arc<Mutex<Shared>>,
    start_pos: f64,
) -> Result<()> {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = ffmpeg::init();
    });

    let mut ictx = format::input(uri)?;
    let dur = ictx.duration();
    if dur > 0 {
        shared.lock().unwrap().duration_secs = dur as f64 / 1_000_000.0;
    }
    log::info!("opened input {uri}, duration={dur}");
    if start_pos > 0.0 {
        let ts = (start_pos * 1_000_000.0) as i64;
        ictx.seek(ts, ..ts).map_err(|e| anyhow!("seek {start_pos}s: {e}"))?;
        log::info!("seeked to {start_pos}s");
    }
    let input = ictx
        .streams()
        .best(media::Type::Audio)
        .ok_or_else(|| anyhow!("no audio stream"))?;
    let stream_index = input.index();
    let context = codec::context::Context::from_parameters(input.parameters())?;
    let mut decoder = context.decoder().audio()?;
    decoder.set_parameters(input.parameters())?;

    let codec = codec::encoder::find_by_name("aac").ok_or_else(|| anyhow!("aac encoder missing"))?;
    let ectx = codec::context::Context::new_with_codec(codec);
    let mut enc = ectx.encoder().audio()?;
    enc.set_rate(48000);
    enc.set_channel_layout(ChannelLayout::STEREO);
    enc.set_format(ffmpeg::format::Sample::F32(ffmpeg::format::sample::Type::Planar));
    enc.set_bit_rate(parse_bitrate(bitrate));
    enc.set_time_base((1, 48000));
    let mut encoder = enc.open_as(codec)?;
    log::info!("encoder opened");

    let mut graph = make_filter(&decoder, &encoder)?;
    log::info!("filter ready");
    let au_period = Duration::from_micros(1024 * 1_000_000 / 48_000);

    for (stream, mut packet) in ictx.packets() {
        if flags.stop.load(Ordering::SeqCst) {
            break;
        }
        while flags.paused.load(Ordering::SeqCst) && !flags.stop.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
        }
        if stream.index() != stream_index {
            continue;
        }
        packet.rescale_ts(stream.time_base(), decoder.time_base());
        decoder.send_packet(&packet).map_err(|e| anyhow!("decoder send_packet: {e}"))?;
        drain_decoder(&mut decoder, &mut graph, &mut encoder, &tx, flags, realtime, au_period)?;
    }
    if !flags.stop.load(Ordering::SeqCst) {
        decoder.send_eof()?;
        drain_decoder(&mut decoder, &mut graph, &mut encoder, &tx, flags, realtime, au_period)?;
        // aresample 等滤镜内部还压着若干样本，必须 flush 后再收一次，否则尾部被丢
        graph.get("in").unwrap().source().flush()?;
        drain_filtered(&mut graph, &mut encoder, &tx, flags, realtime, au_period)?;
        encoder.send_eof()?;
        drain_packets(&mut encoder, &tx, flags, realtime, au_period)?;
    }
    Ok(())
}

fn make_filter(
    decoder: &codec::decoder::Audio,
    encoder: &codec::encoder::Audio,
) -> Result<filter::Graph> {
    let mut graph = filter::Graph::new();
    let args = format!(
        "time_base={}:sample_rate={}:sample_fmt={}:channel_layout=0x{:x}",
        decoder.time_base(),
        decoder.rate(),
        decoder.format().name(),
        decoder.channel_layout().bits()
    );
    graph.add(&filter::find("abuffer").unwrap(), "in", &args)?;
    graph.add(&filter::find("abuffersink").unwrap(), "out", "")?;
    {
        let mut out = graph.get("out").unwrap();
        out.set_sample_format(encoder.format());
        out.set_channel_layout(encoder.channel_layout());
        out.set_sample_rate(encoder.rate());
    }
    graph.output("in", 0)?.input("out", 0)?.parse("aformat=sample_fmts=fltp:channel_layouts=stereo,aresample=48000")?;
    graph.validate()?;
    if let Some(codec) = encoder.codec() {
        if !codec
            .capabilities()
            .contains(codec::capabilities::Capabilities::VARIABLE_FRAME_SIZE)
        {
            graph
                .get("out")
                .unwrap()
                .sink()
                .set_frame_size(encoder.frame_size());
        }
    }
    Ok(graph)
}

fn drain_decoder(
    decoder: &mut codec::decoder::Audio,
    graph: &mut filter::Graph,
    encoder: &mut codec::encoder::Audio,
    tx: &Sender<CapturedAu>,
    flags: &Flags,
    realtime: bool,
    au_period: Duration,
) -> Result<()> {
    let mut decoded = frame::Audio::empty();
    while decoder.receive_frame(&mut decoded).is_ok() {
        if flags.stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        let ts = decoded.timestamp();
        decoded.set_pts(ts);
        graph
            .get("in")
            .unwrap()
            .source()
            .add(&decoded)
            .map_err(|e| anyhow!("filter add: {e}"))?;
        drain_filtered(graph, encoder, tx, flags, realtime, au_period)?;
    }
    Ok(())
}

/// 从滤镜输出端取帧编码：正常解码路径与 EOF flush 之后都走这里。
fn drain_filtered(
    graph: &mut filter::Graph,
    encoder: &mut codec::encoder::Audio,
    tx: &Sender<CapturedAu>,
    flags: &Flags,
    realtime: bool,
    au_period: Duration,
) -> Result<()> {
    let mut filtered = frame::Audio::empty();
    while graph.get("out").unwrap().sink().frame(&mut filtered).is_ok() {
        log::debug!(
            "filtered fmt={} layout={:?} rate={} samples={} enc_fmt={} enc_rate={}",
            filtered.format().name(),
            filtered.channel_layout(),
            filtered.rate(),
            filtered.samples(),
            encoder.format().name(),
            encoder.rate()
        );
        encoder
            .send_frame(&filtered)
            .map_err(|e| anyhow!("encoder send_frame: {e}"))?;
        drain_packets(encoder, tx, flags, realtime, au_period)?;
    }
    Ok(())
}

fn drain_packets(
    encoder: &mut codec::encoder::Audio,
    tx: &Sender<CapturedAu>,
    flags: &Flags,
    realtime: bool,
    au_period: Duration,
) -> Result<()> {
    let mut packet = ffmpeg::Packet::empty();
    while encoder.receive_packet(&mut packet).is_ok() {
        if flags.stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        if tx
            .send(CapturedAu {
                capture_us: now_us(),
                aac: packet.data().unwrap_or(&[]).to_vec(),
            })
            .is_err()
        {
            return Ok(());
        }
        if realtime {
            std::thread::sleep(au_period);
        }
    }
    Ok(())
}

fn parse_bitrate(s: &str) -> usize {
    if let Some(k) = s.strip_suffix('k') {
        k.parse::<usize>().unwrap_or(128) * 1000
    } else {
        s.parse().unwrap_or(128_000)
    }
}

fn now_us() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64
}
