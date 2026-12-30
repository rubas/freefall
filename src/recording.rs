//! Private recordings of desktop and sandbox sessions (`record_sessions = true`), made to
//! find out afterwards where a delay came from.
//!
//! Callers only add to a bounded queue. One thread does the disk work, so a slow or full
//! disk never holds up frames, audio or commands. A recording folder holds:
//!
//! - `settings.json`: version, mode, screen and the options that affect speed
//! - `events.jsonl`: `{"ts","dir","event"}` lines as in `--trace`, plus the timings below
//! - `frames/<number>.jpg`: what Skydive saw around its commands, and a slow steady sample
//! - `mic.ogg`, `system-audio.ogg`: the Opus packets that were sent, written by `freefall-rtc`
use std::{
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::sync::{mpsc::UnboundedSender, oneshot};

use crate::{
    auth::Credentials,
    frame::VideoFrame,
    options::{Mode, Options},
    protocol::Screen,
    session::SessionEvent,
};

mod review;
pub use review::{list, review};

const QUEUED_ENTRIES: usize = 4096;
/// Frames waiting for the thread keep their pixels only up to this number.
const QUEUED_PIXELS: usize = 8;
/// Recent frames stay in memory until a command names the one it was based on.
const RECENT_BYTES: usize = 96 * 1024 * 1024;
const SAMPLE_SECONDS: f64 = 5.0;
/// Time an app gets to react before the frame that shows the result of a command.
const SETTLE_SECONDS: f64 = 0.3;
const KEEP_SECONDS: u64 = 14 * 24 * 60 * 60;
const FINISH_TIMEOUT: Duration = Duration::from_secs(3);
/// Milliseconds between the NTP and Unix epochs.
const NTP_EPOCH_MS: f64 = 2_208_988_800_000.0;
const REDACTED: &str = "<redacted>";

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn millis(duration: Duration) -> f64 {
    (duration.as_secs_f64() * 10_000.0).round() / 10.0
}

/// A handle that does nothing unless the session is recorded.
#[derive(Clone, Default)]
pub struct Recording(Option<Arc<Shared>>);

struct Shared {
    dir: PathBuf,
    queue: SyncSender<Entry>,
    frames: AtomicU64,
    backlog: Arc<Backlog>,
    notice: Arc<Notice>,
}

#[derive(Default)]
struct Backlog {
    pixels: AtomicUsize,
    lost: AtomicU64,
    secrets: Mutex<Vec<String>>,
}

/// Reports the first problem with a recording and stays quiet after that.
#[derive(Default)]
struct Notice {
    told: AtomicBool,
    observer: Option<UnboundedSender<SessionEvent>>,
}

impl Notice {
    fn tell(&self, problem: &str) {
        if self.told.swap(true, Ordering::AcqRel) {
            return;
        }
        let message = format!(
            "[RECORDING] {problem}. The session continues, but its recording is incomplete."
        );
        eprintln!("{message}");
        if let Some(observer) = &self.observer {
            let _ = observer.send(SessionEvent::Log(message));
        }
    }
}

enum Entry {
    Event {
        ts: f64,
        dir: String,
        event: Value,
    },
    Frame {
        ts: f64,
        number: u64,
        timing: Value,
        pixels: Option<VideoFrame>,
    },
    Finish(oneshot::Sender<()>),
}

impl Recording {
    /// Starts a recording if the options ask for one. A folder that can't be created is
    /// reported and leaves the session unrecorded.
    pub(crate) fn start(
        opts: &Options,
        screen: Screen,
        observer: Option<UnboundedSender<SessionEvent>>,
    ) -> Self {
        if !opts.record_sessions() {
            return Self::default();
        }
        let notice = Notice {
            observer,
            ..Default::default()
        };
        let started = SystemTime::now();
        let opened = sessions_dir().and_then(|sessions| {
            let dir = create_folder(&sessions, started)?;
            write_settings(&dir, opts, screen, started)?;
            let events = create_file(&dir.join("events.jsonl"))?;
            Ok((sessions, dir, events))
        });
        match opened {
            Ok((sessions, dir, events)) => {
                println!("[RECORDING] Saving this session to {}", dir.display());
                Self::launch(dir, events, notice, move || prune(&sessions, started))
            }
            Err(e) => {
                notice.tell(&format!("Can't record this session: {e:#}"));
                Self::default()
            }
        }
    }

    fn launch(
        dir: PathBuf,
        events: File,
        notice: Notice,
        prepare: impl FnOnce() + Send + 'static,
    ) -> Self {
        let (queue, entries) = mpsc::sync_channel(QUEUED_ENTRIES);
        let backlog = Arc::new(Backlog::default());
        let notice = Arc::new(notice);
        let mut writer = Writer {
            dir: dir.clone(),
            events,
            backlog: Arc::clone(&backlog),
            recent: VecDeque::new(),
            last_image: None,
            acted: false,
            settling: None,
        };
        let problem = Arc::clone(&notice);
        let spawned = std::thread::Builder::new()
            .name("recording".into())
            .spawn(move || {
                prepare();
                // Returning closes the queue, which turns every later call into a no-op.
                if let Err(e) = writer.run(&entries) {
                    problem.tell(&format!("Recording stopped: {e:#}"));
                }
            });
        if let Err(e) = spawned {
            notice.tell(&format!("Can't record this session: {e}"));
            return Self::default();
        }
        Self(Some(Arc::new(Shared {
            dir,
            queue,
            frames: AtomicU64::new(0),
            backlog,
            notice,
        })))
    }

    pub(crate) fn dir(&self) -> Option<&Path> {
        self.0.as_ref().map(|shared| shared.dir.as_path())
    }

    /// Keeps the credentials of this session out of everything that is written.
    pub(crate) fn redact(&self, creds: &Credentials) {
        if let Some(shared) = &self.0 {
            let account = creds.account_id().unwrap_or_default();
            shared
                .backlog
                .secrets
                .lock()
                .unwrap()
                .extend([creds.access_token(), account].map(|s| s.trim().to_owned()));
        }
    }

    pub(crate) fn event(&self, ts: f64, dir: &str, event: &Value) {
        if let Some(shared) = &self.0 {
            shared.add(Entry::Event {
                ts,
                dir: dir.to_owned(),
                event: event.clone(),
            });
        }
    }

    /// Records an event from `freefall-rtc`. Returns true if it was meant only for the recording.
    pub(crate) fn worker_event(&self, event: &Value) -> bool {
        let Some(shared) = &self.0 else { return false };
        let kind = event["kind"].as_str().unwrap_or_default();
        match kind {
            "ice_state" => self.event(unix_now(), "ice", &json!({"state": event["state"]})),
            "recording_failed" => shared
                .notice
                .tell(event["message"].as_str().unwrap_or("Audio is not recorded")),
            "frame_sent" | "speech" | "audio_gap" => {
                let ts = event["at"].as_f64().unwrap_or_else(unix_now);
                self.event(ts, kind, event);
            }
            _ => return false,
        }
        kind != "ice_state"
    }

    /// Call with the result of each capture, then `Shot::written` once the frame is on its way.
    pub(crate) fn captured(
        &self,
        began: Instant,
        frame: &Result<Option<VideoFrame>>,
    ) -> Option<Shot> {
        let shared = self.0.as_ref()?;
        let took = began.elapsed();
        let ts = unix_now() - took.as_secs_f64();
        match frame {
            Ok(frame) => Some(Shot {
                shared: Arc::clone(shared),
                ts,
                took,
                ready: Instant::now(),
                frame: frame.clone(),
                written: false,
            }),
            Err(e) => {
                let event = json!({"capture_ms": millis(took), "error": format!("{e:#}")});
                self.event(ts, "frame_failed", &event);
                None
            }
        }
    }

    pub(crate) fn command_begin(&self, id: &str, kind: &str, batch: u64, waited: Duration) {
        if self.0.is_some() {
            let event = json!({"command_id": id, "type": kind, "batch": batch, "waited_ms": millis(waited)});
            self.event(unix_now(), "command_begin", &event);
        }
    }

    pub(crate) fn command_end(&self, id: &str, began: Instant, error: Option<&anyhow::Error>) {
        if self.0.is_some() {
            let mut event =
                json!({"command_id": id, "ms": millis(began.elapsed()), "status": "succeeded"});
            if let Some(e) = error {
                event["status"] = json!(if was_skipped(e) { "skipped" } else { "failed" });
                event["reason"] = json!(format!("{e:#}"));
            }
            self.event(unix_now(), "command_end", &event);
        }
    }

    /// Writes the outcome and waits briefly until everything queued is on disk.
    pub(crate) async fn finish(&self, result: &Result<()>) {
        let Some(shared) = &self.0 else { return };
        let queue = shared.queue.clone();
        let error = result.as_ref().err().map(|e| format!("{e:#}"));
        let closed = Entry::Event {
            ts: unix_now(),
            dir: "closed".into(),
            event: json!({"error": error}),
        };
        let (done, finished) = oneshot::channel();
        // Waiting for room in a full queue must not block the runtime.
        std::thread::spawn(move || {
            let _ = queue.send(closed);
            let _ = queue.send(Entry::Finish(done));
        });
        let _ = tokio::time::timeout(FINISH_TIMEOUT, finished).await;
    }
}

/// The command never ran, as opposed to running and failing.
fn was_skipped(error: &anyhow::Error) -> bool {
    let message = error.to_string();
    error.is::<crate::backend::takeover::LocalInput>()
        || ["Skipped", "Waiting for", "Display changed"]
            .iter()
            .any(|start| message.starts_with(start))
}

impl Shared {
    fn add(&self, entry: Entry) {
        if let Err(TrySendError::Full(entry)) = self.queue.try_send(entry) {
            self.backlog.lost.fetch_add(1, Ordering::Relaxed);
            if let Entry::Frame {
                pixels: Some(_), ..
            } = entry
            {
                self.backlog.pixels.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

/// A captured frame on its way to the peer.
pub(crate) struct Shot {
    shared: Arc<Shared>,
    ts: f64,
    took: Duration,
    ready: Instant,
    frame: Option<VideoFrame>,
    written: bool,
}

impl Shot {
    pub(crate) fn written(mut self) {
        self.written = true;
        let backlog = &self.shared.backlog;
        let queued = backlog.pixels.fetch_add(1, Ordering::Relaxed);
        let pixels = self.frame.take().filter(|_| queued < QUEUED_PIXELS);
        if pixels.is_none() {
            backlog.pixels.fetch_sub(1, Ordering::Relaxed);
        }
        self.shared.add(Entry::Frame {
            ts: self.ts,
            // `freefall-rtc` counts the frames it reads in the same order.
            number: self.shared.frames.fetch_add(1, Ordering::Relaxed) + 1,
            timing: json!({
                "capture_ms": millis(self.took),
                "handoff_ms": millis(self.ready.elapsed()),
            }),
            pixels,
        });
    }
}

impl Drop for Shot {
    fn drop(&mut self) {
        if !self.written {
            self.shared.add(Entry::Event {
                ts: self.ts,
                dir: "frame_dropped".into(),
                event: json!({"capture_ms": millis(self.took)}),
            });
        }
    }
}

/// Consecutive frames with the same content.
struct Recent {
    /// Number and sending time of each frame.
    sent: Vec<(u64, f64)>,
    pixels: VideoFrame,
    file: Option<String>,
}

struct Writer {
    dir: PathBuf,
    events: File,
    backlog: Arc<Backlog>,
    recent: VecDeque<Recent>,
    last_image: Option<f64>,
    /// The latest batch did more than wait.
    acted: bool,
    /// When Skydive got the results of a batch whose effect isn't saved yet.
    settling: Option<f64>,
}

impl Writer {
    fn run(&mut self, entries: &mpsc::Receiver<Entry>) -> Result<()> {
        for entry in entries {
            match entry {
                Entry::Event { ts, dir, event } => {
                    self.write(ts, &dir, &event)?;
                    self.follow(ts, &dir, &event)?;
                }
                Entry::Frame {
                    ts,
                    number,
                    timing,
                    pixels,
                } => self.frame(ts, number, timing, pixels)?,
                Entry::Finish(done) => {
                    if let Some(newest) = self.recent.len().checked_sub(1)
                        && self.recent[newest].file.is_none()
                    {
                        self.save(unix_now(), newest, None, "end")?;
                    }
                    let _ = done.send(());
                }
            }
            let lost = self.backlog.lost.swap(0, Ordering::Relaxed);
            if lost > 0 {
                self.write(unix_now(), "recording", &json!({"lost_entries": lost}))?;
            }
        }
        Ok(())
    }

    fn write(&mut self, ts: f64, dir: &str, event: &Value) -> Result<()> {
        let mut event = event.clone();
        redact_identity(&mut event);
        let mut line = json!({"ts": ts, "dir": dir, "event": event}).to_string();
        for secret in self.backlog.secrets.lock().unwrap().iter() {
            if !secret.is_empty() {
                line = line.replace(secret, REDACTED);
            }
        }
        line = redact_tokens(&line);
        line.push('\n');
        self.events
            .write_all(line.as_bytes())
            .context("Writing events.jsonl")
    }

    fn frame(
        &mut self,
        ts: f64,
        number: u64,
        mut timing: Value,
        pixels: Option<VideoFrame>,
    ) -> Result<()> {
        timing["frame"] = json!(number);
        let Some(pixels) = pixels else {
            return self.write(ts, "frame", &timing);
        };
        self.backlog.pixels.fetch_sub(1, Ordering::Relaxed);
        let same = self
            .recent
            .back()
            .is_some_and(|recent| recent.pixels.same_content(&pixels));
        timing["unchanged"] = json!(same);
        self.write(ts, "frame", &timing)?;
        let sent = (number, unix_now());
        if same {
            self.recent.back_mut().unwrap().sent.push(sent);
        } else {
            self.recent.push_back(Recent {
                sent: vec![sent],
                pixels,
                file: None,
            });
            while self.recent.len() > 1
                && self.recent.iter().map(|r| size(&r.pixels)).sum::<usize>() > RECENT_BYTES
            {
                self.recent.pop_front();
            }
        }
        let newest = self.recent.len() - 1;
        if self.settling.is_some_and(|at| ts >= at + SETTLE_SECONDS) {
            self.settling = None;
            self.save(ts, newest, Some(number), "after")?;
        } else if self.recent[newest].file.is_none()
            && self.last_image.is_none_or(|at| ts >= at + SAMPLE_SECONDS)
        {
            self.save(ts, newest, Some(number), "sample")?;
        }
        Ok(())
    }

    fn follow(&mut self, ts: f64, dir: &str, event: &Value) -> Result<()> {
        match (dir, event["type"].as_str()) {
            ("frame_sent", _) => {
                let sent = self
                    .recent
                    .iter_mut()
                    .rev()
                    .flat_map(|recent| recent.sent.iter_mut().rev())
                    .find(|(number, _)| event["frame"] == *number);
                if let Some((_, at)) = sent {
                    *at = ts;
                }
            }
            ("in", Some("computer.commands")) => {
                let Some(update) = event["updates"].as_array().and_then(|updates| {
                    updates
                        .iter()
                        .rfind(|update| update["op"] == "ready" && !is_wait(&update["command"]))
                }) else {
                    return Ok(());
                };
                self.acted = true;
                // The service doesn't always say which frame it used.
                let Some(at) = seen_at(update) else {
                    let Some(newest) = self.recent.len().checked_sub(1) else {
                        return Ok(());
                    };
                    return self.save(ts, newest, None, "latest");
                };
                match self.nearest(at) {
                    Some((index, number)) => self.save(ts, index, Some(number), "before")?,
                    None => self.write(
                        ts,
                        "image",
                        &json!({"why": "before", "error": "the frame is no longer in memory"}),
                    )?,
                }
            }
            ("out", Some("computer.command.results")) if self.acted => {
                self.acted = false;
                self.settling = Some(ts);
            }
            _ => {}
        }
        Ok(())
    }

    /// The frame sent closest to `at`, unless it has already left the memory.
    fn nearest(&self, at: f64) -> Option<(usize, u64)> {
        let (_, oldest) = self.recent.front()?.sent.first()?;
        if at < oldest - 1.0 {
            return None;
        }
        self.recent
            .iter()
            .enumerate()
            .flat_map(|(index, recent)| recent.sent.iter().map(move |sent| (index, sent)))
            .min_by(|(_, (_, a)), (_, (_, b))| (a - at).abs().total_cmp(&(b - at).abs()))
            .map(|(index, (number, _))| (index, *number))
    }

    fn save(&mut self, ts: f64, index: usize, number: Option<u64>, why: &str) -> Result<()> {
        let recent = &mut self.recent[index];
        let newest = recent.sent.last().map_or(0, |(number, _)| *number);
        let number = number.unwrap_or(newest);
        let file = match &recent.file {
            Some(file) => file.clone(),
            None => {
                let jpeg = match recent.pixels.clone().into_jpeg_bytes() {
                    Ok(jpeg) => jpeg,
                    Err(e) => {
                        let event = json!({"why": why, "frame": number, "error": e.to_string()});
                        return self.write(ts, "image", &event);
                    }
                };
                let file = format!("frames/{number:06}.jpg");
                create_file(&self.dir.join(&file))?
                    .write_all(&jpeg)
                    .with_context(|| format!("Writing {file}"))?;
                recent.file = Some(file.clone());
                file
            }
        };
        self.last_image = Some(ts);
        self.write(
            ts,
            "image",
            &json!({"why": why, "frame": number, "file": file}),
        )
    }
}

fn size(frame: &VideoFrame) -> usize {
    match frame {
        VideoFrame::Jpeg(data) | VideoFrame::Raw { data, .. } => data.len(),
    }
}

fn is_wait(command: &Value) -> bool {
    matches!(
        command["type"].as_str(),
        Some("computer.wait" | "computer.sleep")
    )
}

/// Unix time in seconds at which the frame behind a command was sent.
fn seen_at(update: &Value) -> Option<f64> {
    let ms = update["input_video_capture_ntp_ms"]
        .as_f64()
        .filter(|ms| *ms > 0.0)?;
    Some(
        (if ms > NTP_EPOCH_MS {
            ms - NTP_EPOCH_MS
        } else {
            ms
        }) / 1000.0,
    )
}

/// Drops the values of fields in which the service could echo who is signed in.
fn redact_identity(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if matches!(
                    key.as_str(),
                    "access_token"
                        | "refresh_token"
                        | "id_token"
                        | "authorization"
                        | "account_id"
                        | "chatgpt_account_id"
                        | "chatgpt_user_id"
                        | "user_id"
                        | "organization_id"
                        | "email"
                ) && !value.is_null()
                {
                    *value = json!(REDACTED);
                } else {
                    redact_identity(value);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact_identity),
        _ => {}
    }
}

/// Removes anything shaped like a JSON Web Token, whoever it belongs to.
fn redact_tokens(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(start) = rest.find("eyJ") {
        let token = &rest[start..];
        let end = token
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
            .unwrap_or(token.len());
        out.push_str(&rest[..start]);
        out.push_str(if end >= 30 && token[..end].contains('.') {
            REDACTED
        } else {
            &token[..end]
        });
        rest = &token[end..];
    }
    out.push_str(rest);
    out
}

fn sessions_dir() -> Result<PathBuf> {
    Ok(crate::config::default_state_dir()
        .context("No user state directory")?
        .join("sessions"))
}

fn create_dir(path: &Path, recursive: bool) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn create_file(path: &Path) -> Result<File> {
    let mut open = OpenOptions::new();
    open.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.mode(0o600);
    }
    open.open(path)
        .with_context(|| format!("Creating {}", path.display()))
}

fn create_folder(sessions: &Path, started: SystemTime) -> Result<PathBuf> {
    create_dir(sessions, true).with_context(|| format!("Creating {}", sessions.display()))?;
    let id = id_for(started);
    let mut dir = sessions.join(&id);
    let mut attempt = 1;
    while let Err(e) = create_dir(&dir, false) {
        if e.kind() != std::io::ErrorKind::AlreadyExists || attempt == 100 {
            return Err(e).with_context(|| format!("Creating {}", dir.display()));
        }
        attempt += 1;
        dir = sessions.join(format!("{id}-{attempt}"));
    }
    create_dir(&dir.join("frames"), false)?;
    Ok(dir)
}

fn write_settings(dir: &Path, opts: &Options, screen: Screen, started: SystemTime) -> Result<()> {
    let compositor = match opts.mode {
        Mode::Linux => format!("{:?}", crate::backend::capture::current_compositor()),
        mode => format!("{mode:?}"),
    };
    let settings = json!({
        "version": env!("CARGO_PKG_VERSION"),
        "started_at": started.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64(),
        "mode": opts.mode,
        "compositor": compositor,
        "transport": opts.transport(),
        "screen": {"width": screen.width, "height": screen.height},
        "fps": opts.fps(),
        "reasoning_effort": opts.reasoning_effort(),
        "microphone": opts.mic(),
        "audio_input_file": opts.audio_input.is_some(),
        "system_audio": opts.system_audio(),
        "play_audio": opts.play_audio(),
        "speak_labels": opts.speak_labels(),
        "overlay": opts.overlay(),
        "typewriter": opts.typewriter_enabled(),
        "planner": opts.planner_enabled(),
        "task_memory": opts.task_memory_enabled(),
        "timeout_seconds": opts.limit().map(|limit| limit.as_secs_f64()),
    });
    create_file(&dir.join("settings.json"))?
        .write_all(format!("{settings:#}\n").as_bytes())
        .context("Writing settings.json")
}

/// Deletes recordings that are over 14 days old. Other files in the folder stay.
fn prune(sessions: &Path, now: SystemTime) {
    let now = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    for entry in fs::read_dir(sessions).into_iter().flatten().flatten() {
        let expired = entry
            .file_name()
            .to_str()
            .and_then(started_at)
            .is_some_and(|started| now.saturating_sub(started) > KEEP_SECONDS);
        if expired && let Err(e) = fs::remove_dir_all(entry.path()) {
            eprintln!("[RECORDING] Can't delete {}: {e}", entry.path().display());
        }
    }
}

/// Folder name for a start time, in UTC, such as `2026-12-30T06-51-33Z`.
fn id_for(time: SystemTime) -> String {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Civil date from days since 1970, counting years from March.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * from_march + 2) / 5 + 1;
    let month = (from_march + 2) % 12 + 1;
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}-{:02}-{:02}Z",
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}

/// Unix seconds for a folder name from `id_for`, with or without a counter.
fn started_at(id: &str) -> Option<u64> {
    let (time, counter) = id.split_once('Z')?;
    if !counter.is_empty() {
        counter.strip_prefix('-')?.parse::<u32>().ok()?;
    }
    let (date, clock) = time.split_once('T')?;
    let numbers = |text: &str| -> Option<[i64; 3]> {
        let parts: Vec<i64> = text
            .split('-')
            .map(|part| part.parse().ok())
            .collect::<Option<_>>()?;
        parts.try_into().ok()
    };
    let ([year, month, day], [hour, minute, second]) = (numbers(date)?, numbers(clock)?);
    let shifted = if month <= 2 { year - 1 } else { year };
    let era = shifted.div_euclid(400);
    let year_of_era = shifted.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    u64::try_from(days * 86_400 + hour * 3600 + minute * 60 + second).ok()
}

#[cfg(test)]
mod tests;
