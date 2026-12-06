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
    /// 只停当前转码线程（Seek 复用同一个 CastSession 时不拆连接）。
    tc_stop: Arc<AtomicBool>,
    /// 运行期 seek 请求（秒）：复用同一个 ictx，不重新打开网络流。
    seek: Arc<Mutex<Option<f64>>>,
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
    // 当前转码线程句柄：Seek 复用同一个 CastSession，只让转码线程在 ictx 上 seek。
    let mut tc_handle: Option<std::thread::JoinHandle<()>> = None;
    // 存活快照的节流：掉线前最后一次快照要能落盘。
    let mut last_alive = Instant::now();
    // 接收端状态探针的节流：stats() 要锁并克隆每个接收端的统计，1 s 采一次足够。
    let mut last_probe = Instant::now();
    loop {
        let cmd = match rx.recv_timeout(Duration::from_millis(250)) {
            Ok(cmd) => cmd,
            Err(RecvTimeoutError::Timeout) => {
                // 解码线程结束（播完或出错）：回收 session、释放锁，避免卡在 PLAYING。
                let ended = flags.as_ref().is_some_and(|f| f.ended.load(Ordering::SeqCst));
                let probe = last_probe.elapsed() >= Duration::from_secs(1);
                if probe {
                    last_probe = Instant::now();
                }
                // 每条接收端都带 error 等价于「已无可用接收端」：健康的接收端 error 为 None，
                // 掉线的会被 cozyting 的监督线程标成 reconnecting/failed 并留在 stats 视图里。
                // start_cast 里关掉了 auto_reconnect，cozyting 不会再接回来，只能由这一层回收，
                // 否则 transport 和音箱锁会一直挂到下一次 Stop。
                let lost = probe
                    && !ended
                    && session.as_ref().is_some_and(|s| s.stats().iter().all(|r| r.error.is_some()));
                if ended {
                    log::info!("playback finished: {playing_uri}");
                } else if lost {
                    let transport = shared.lock().unwrap().transport.clone();
                    if let Some(s) = session.as_ref() {
                        log::warn!(
                            "session lost: speakers={targets:?} transport={transport} stats={}",
                            s.stats_json()
                        );
                    }
                }
                if ended || lost {
                    stop_current(&mut session, &mut flags, &mut tc_handle, &locks, &session_id, true);
                    playing_uri.clear();
                    let mut sh = shared.lock().unwrap();
                    sh.transport = if sh.uri.is_empty() { STATE_NO_MEDIA } else { STATE_STOPPED }.to_string();
                    sh.started = None;
                    sh.elapsed_before = Duration::ZERO;
                }
                // 每分钟一次存活快照。掉线时依赖会打 `unhealthy (error=...)`，把这条快照和它
                // 对照就能看出音箱是从哪一刻起不再回心跳、掉线前 transport 是暂停还是播放。
                if session.is_some() && last_alive.elapsed() >= Duration::from_secs(60) {
                    let transport = shared.lock().unwrap().transport.clone();
                    if let Some(s) = session.as_ref() {
                        log::info!(
                            "session alive: speakers={targets:?} transport={transport} {}",
                            s.stats_json()
                        );
                    }
                    last_alive = Instant::now();
                }
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };
        match cmd {
            Cmd::Play => {
                let (transport, uri) = {
                    let s = shared.lock().unwrap();
                    (s.transport.clone(), s.uri.clone())
                };
                if transport == STATE_PAUSED && playing_uri == uri {
                    log::info!("cmd Play: resume (same uri)");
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
                // 正在播放同一 URI 时收到重复 Play（部分控制端会周期性发）：
                // DLNA 语义下应按幂等处理，不能 stop + 从 0 重建，否则每次 Play 都重播一遍。
                if transport == STATE_PLAYING && playing_uri == uri {
                    continue;
                }
                log::info!("cmd Play: start session, prev_transport={transport}");
                stop_current(&mut session, &mut flags, &mut tc_handle, &locks, &session_id, false);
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
                    Ok((s, f, h)) => {
                        session = Some(s);
                        flags = Some(f);
                        tc_handle = Some(h);
                        playing_uri = uri;
                        // 新会话重新计时，避免刚起播就补打一条存活快照。
                        last_alive = Instant::now();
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
                let transport = shared.lock().unwrap().transport.clone();
                log::info!("cmd Pause: transport={transport}");
                if transport == STATE_PLAYING {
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
                log::info!("cmd Seek: {secs}s");
                let (uri, was_paused) = {
                    let s = shared.lock().unwrap();
                    (s.uri.clone(), s.transport == STATE_PAUSED)
                };
                if uri.is_empty() {
                    continue;
                }
                let pos = secs.max(0.0);
                // 播放中 Seek：只重启转码线程，保持 MiPlay 会话，避免重连的 1-2 秒静音。
                if !was_paused && playing_uri == uri && tc_handle.is_some() {
                    if let (Some(f), Some(s)) = (flags.as_mut(), session.as_ref()) {
                        // 让正在运行的转码线程在同一 ictx 上 seek，不重开网络流、不拆会话。
                        f.seek.lock().unwrap().replace(pos);
                        // 清掉旧转码可能残留的 AU，并让 cozyting 重锚时间线。
                        let _ = s.switch_source();
                        let mut sh = shared.lock().unwrap();
                        sh.transport = STATE_PLAYING.to_string();
                        sh.elapsed_before = Duration::from_secs_f64(pos);
                        sh.started = Some(Instant::now());
                        continue;
                    }
                }
                stop_current(&mut session, &mut flags, &mut tc_handle, &locks, &session_id, false);
                playing_uri.clear();
                {
                    let mut sh = shared.lock().unwrap();
                    sh.transport = STATE_TRANSITIONING.to_string();
                    sh.elapsed_before = Duration::from_secs_f64(pos);
                    sh.started = None;
                }
                match start_cast(&targets, &uri, bitrate, realtime, &shared, pos) {
                    Ok((s, f, h)) => {
                        if was_paused {
                            // 暂停中 seek：停在目标位置，不自动开始播放
                            f.paused.store(true, Ordering::SeqCst);
                            let _ = s.pause();
                        }
                        session = Some(s);
                        flags = Some(f);
                        tc_handle = Some(h);
                        playing_uri = uri;
                        // 新会话重新计时，避免刚起播就补打一条存活快照。
                        last_alive = Instant::now();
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
                log::info!("cmd Stop: transport={}", shared.lock().unwrap().transport);
                stop_current(&mut session, &mut flags, &mut tc_handle, &locks, &session_id, true);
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
    stop_current(&mut session, &mut flags, &mut tc_handle, &locks, &session_id, true);
}

fn stop_current(
    session: &mut Option<CastSession>,
    flags: &mut Option<Flags>,
    tc_handle: &mut Option<std::thread::JoinHandle<()>>,
    locks: &SpeakerLocks,
    owner: &str,
    release: bool,
) {
    if release {
        locks.release(owner);
    }
    if let Some(f) = flags.take() {
        f.stop.store(true, Ordering::SeqCst);
        f.tc_stop.store(true, Ordering::SeqCst);
        f.paused.store(false, Ordering::SeqCst);
    }
    if let Some(h) = tc_handle.take() {
        let _ = h.join();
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
) -> Result<(CastSession, Flags, std::thread::JoinHandle<()>)> {
    let flags = Flags {
        stop: Arc::new(AtomicBool::new(false)),
        paused: Arc::new(AtomicBool::new(false)),
        ended: Arc::new(AtomicBool::new(false)),
        tc_stop: Arc::new(AtomicBool::new(false)),
        seek: Arc::new(Mutex::new(None)),
    };
    let (tx, rx) = channel::<CapturedAu>();

    let uri2 = uri.to_string();
    let bitrate2 = bitrate.to_string();
    let flags2 = flags.clone();
    let tc_stop2 = flags.tc_stop.clone();
    let shared2 = shared.clone();
    let handle = std::thread::spawn(move || {
        if let Err(e) =
            transcode(&uri2, &bitrate2, realtime, tx, &flags2, &tc_stop2, &shared2, start_pos)
        {
            if !flags2.stop.load(Ordering::SeqCst) && !tc_stop2.load(Ordering::SeqCst) {
                log::error!("transcode error: {e:#}");
            }
        }
        // Seek 引起的转码停止不算播放结束，避免 worker 误判并释放会话。
        if !flags2.stop.load(Ordering::SeqCst) && !tc_stop2.load(Ordering::SeqCst) {
            flags2.ended.store(true, Ordering::SeqCst);
        }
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
            Ok((s, flags, handle))
        }
        Err(e) => {
            flags.stop.store(true, Ordering::SeqCst);
            Err(e.into())
        }
    }
}

fn open_encoder(bitrate: &str) -> Result<codec::encoder::Audio> {
    let codec = codec::encoder::find_by_name("aac").ok_or_else(|| anyhow!("aac encoder missing"))?;
    let ectx = codec::context::Context::new_with_codec(codec);
    let mut enc = ectx.encoder().audio()?;
    enc.set_rate(48000);
    enc.set_channel_layout(ChannelLayout::STEREO);
    enc.set_format(ffmpeg::format::Sample::F32(ffmpeg::format::sample::Type::Planar));
    enc.set_bit_rate(parse_bitrate(bitrate));
    enc.set_time_base((1, 48000));
    enc.open_as(codec).map_err(Into::into)
}

#[allow(clippy::too_many_arguments)]
fn transcode(
    uri: &str,
    bitrate: &str,
    realtime: bool,
    tx: Sender<CapturedAu>,
    flags: &Flags,
    tc_stop: &Arc<AtomicBool>,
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

    let mut encoder = open_encoder(bitrate)?;
    log::info!("encoder opened");

    let mut graph = make_filter(&decoder, &encoder)?;
    log::info!("filter ready");
    let au_period = Duration::from_micros(1024 * 1_000_000 / 48_000);
    // 下一帧的计划发送时刻：按帧间隔递增而不是每帧固定 sleep，
    // 用于补偿解码/编码耗时，避免发送速率低于实时导致接收端欠载。
    let mut next_due: Option<Instant> = None;

    loop {
        // 运行期 seek：复用同一个 ictx，避免重新打开网络流重读 moov（B 站 mp4 可达 6.8MB）。
        if let Some(pos) = flags.seek.lock().unwrap().take() {
            let ts = (pos * 1_000_000.0) as i64;
            ictx.seek(ts, ..ts).map_err(|e| anyhow!("seek {pos}s: {e}"))?;
            decoder.flush();
            // 编码器/滤镜状态不能跨 seek 复用，重建；ictx 保持打开。
            encoder = open_encoder(bitrate)?;
            graph = make_filter(&decoder, &encoder)?;
            next_due = None;
            continue;
        }
        if flags.stop.load(Ordering::SeqCst) || tc_stop.load(Ordering::SeqCst) {
            break;
        }
        while flags.paused.load(Ordering::SeqCst)
            && !flags.stop.load(Ordering::SeqCst)
            && !tc_stop.load(Ordering::SeqCst)
        {
            std::thread::sleep(Duration::from_millis(20));
        }
        let (idx, tb, mut packet) = {
            let mut packets = ictx.packets();
            match packets.next() {
                Some((stream, packet)) => (stream.index(), stream.time_base(), packet),
                None => break,
            }
        };
        if idx != stream_index {
            continue;
        }
        packet.rescale_ts(tb, decoder.time_base());
        decoder.send_packet(&packet).map_err(|e| anyhow!("decoder send_packet: {e}"))?;
        drain_decoder(&mut decoder, &mut graph, &mut encoder, &tx, flags, tc_stop, realtime, au_period, &mut next_due)?;
    }
    if !flags.stop.load(Ordering::SeqCst) {
        decoder.send_eof()?;
        drain_decoder(&mut decoder, &mut graph, &mut encoder, &tx, flags, tc_stop, realtime, au_period, &mut next_due)?;
        // aresample 等滤镜内部还压着若干样本，必须 flush 后再收一次，否则尾部被丢
        graph.get("in").unwrap().source().flush()?;
        drain_filtered(&mut graph, &mut encoder, &tx, flags, tc_stop, realtime, au_period, &mut next_due)?;
        encoder.send_eof()?;
        drain_packets(&mut encoder, &tx, flags, tc_stop, realtime, au_period, &mut next_due)?;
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

#[allow(clippy::too_many_arguments)]
fn drain_decoder(
    decoder: &mut codec::decoder::Audio,
    graph: &mut filter::Graph,
    encoder: &mut codec::encoder::Audio,
    tx: &Sender<CapturedAu>,
    flags: &Flags,
    tc_stop: &Arc<AtomicBool>,
    realtime: bool,
    au_period: Duration,
    next_due: &mut Option<Instant>,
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
        drain_filtered(graph, encoder, tx, flags, tc_stop, realtime, au_period, next_due)?;
    }
    Ok(())
}

/// 从滤镜输出端取帧编码：正常解码路径与 EOF flush 之后都走这里。
#[allow(clippy::too_many_arguments)]
fn drain_filtered(
    graph: &mut filter::Graph,
    encoder: &mut codec::encoder::Audio,
    tx: &Sender<CapturedAu>,
    flags: &Flags,
    tc_stop: &Arc<AtomicBool>,
    realtime: bool,
    au_period: Duration,
    next_due: &mut Option<Instant>,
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
        drain_packets(encoder, tx, flags, tc_stop, realtime, au_period, next_due)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn drain_packets(
    encoder: &mut codec::encoder::Audio,
    tx: &Sender<CapturedAu>,
    flags: &Flags,
    tc_stop: &Arc<AtomicBool>,
    realtime: bool,
    au_period: Duration,
    next_due: &mut Option<Instant>,
) -> Result<()> {
    let mut packet = ffmpeg::Packet::empty();
    while encoder.receive_packet(&mut packet).is_ok() {
        if flags.stop.load(Ordering::SeqCst) || tc_stop.load(Ordering::SeqCst) {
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
            // 起播时先预填约 2 秒音频：否则 runway（14 AU ≈ 0.3s）播完后
            // 转码供给稍有抖动就会断音（表现为“一小段声音后又没声”）。
            let due = next_due.get_or_insert_with(|| {
                Instant::now()
                    .checked_sub(Duration::from_secs(2))
                    .unwrap_or_else(Instant::now)
            });
            *due += au_period;
            let now = Instant::now();
            if *due > now {
                std::thread::sleep(*due - now);
            }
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
