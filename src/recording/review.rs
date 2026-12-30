//! Reads recordings for `freefall --sessions` and `freefall --review`.
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use serde_json::Value;

use super::{is_wait, seen_at, sessions_dir, started_at, unix_now};
// Texts come from the screen and the service, so this keeps escape codes out of the terminal.
use crate::session::marker_text;

/// A capture gets a line in the timeline from here on, if it also took twice the median.
const SLOW_CAPTURE_MS: f64 = 250.0;
const FRAME_GAP_SECONDS: f64 = 1.0;

struct Event {
    ts: f64,
    dir: String,
    event: Value,
}

struct Loaded {
    dir: PathBuf,
    settings: Value,
    events: Vec<Event>,
    /// Lines that can't be read, such as the last one after a crash.
    broken: usize,
}

impl Loaded {
    fn read(dir: &Path) -> Result<Self> {
        let settings = fs::read(dir.join("settings.json"))
            .ok()
            .and_then(|text| serde_json::from_slice(&text).ok())
            .unwrap_or_default();
        let path = dir.join("events.jsonl");
        let text = fs::read(&path).with_context(|| format!("Reading {}", path.display()))?;
        let mut loaded = Self {
            dir: dir.to_owned(),
            settings,
            events: Vec::new(),
            broken: 0,
        };
        for line in String::from_utf8_lossy(&text).lines() {
            match serde_json::from_str::<Value>(line) {
                Ok(mut row) if row["ts"].is_number() => loaded.events.push(Event {
                    ts: row["ts"].as_f64().unwrap_or_default(),
                    dir: row["dir"].as_str().unwrap_or_default().to_owned(),
                    event: row["event"].take(),
                }),
                _ => loaded.broken += 1,
            }
        }
        loaded.events.sort_by(|a, b| a.ts.total_cmp(&b.ts));
        Ok(loaded)
    }

    fn all<'a>(&'a self, dir: &'a str) -> impl DoubleEndedIterator<Item = &'a Event> {
        self.events.iter().filter(move |event| event.dir == dir)
    }

    fn start(&self) -> f64 {
        self.settings["started_at"]
            .as_f64()
            .or(self.events.first().map(|event| event.ts))
            .unwrap_or_default()
    }

    fn length(&self) -> f64 {
        self.events
            .last()
            .map_or(0.0, |event| event.ts - self.start())
    }

    fn outcome(&self) -> String {
        if let Ok(reason) = fs::read_to_string(self.dir.join("stopped.txt")) {
            return format!("RECORDING STOPPED EARLY: {}", marker_text(&reason));
        }
        match self.all("closed").next_back() {
            None => "no end recorded (crashed, killed or still running)".into(),
            Some(closed) => match closed.event["error"].as_str() {
                Some(error) => format!("ended with an error: {}", marker_text(error)),
                None => "ended normally".into(),
            },
        }
    }
}

struct Command {
    id: String,
    summary: String,
    kind: String,
    wait: bool,
    /// When Skydive first mentioned it. Longer commands stream in after that.
    arrived: f64,
    ready: f64,
    seen: Option<f64>,
    waited_ms: Option<f64>,
    end: Option<End>,
}

struct End {
    ms: f64,
    status: String,
    reason: Option<String>,
}

/// Commands in the order they became ready.
fn commands(loaded: &Loaded) -> Vec<Command> {
    let mut first = HashMap::new();
    let mut index = HashMap::new();
    let mut commands: Vec<Command> = Vec::new();
    for Event { ts, dir, event } in &loaded.events {
        match dir.as_str() {
            "in" if event["type"] == "computer.commands" => {
                for update in event["updates"].as_array().into_iter().flatten() {
                    let Some(id) = update["command_id"].as_str() else {
                        continue;
                    };
                    let arrived = *first.entry(id).or_insert(*ts);
                    if update["op"] != "ready" || index.contains_key(id) {
                        continue;
                    }
                    let command = &update["command"];
                    index.insert(id, commands.len());
                    commands.push(Command {
                        id: id.to_owned(),
                        summary: describe(command),
                        kind: name(command).to_owned(),
                        wait: is_wait(command),
                        arrived,
                        ready: *ts,
                        seen: seen_at(update),
                        waited_ms: None,
                        end: None,
                    });
                }
            }
            "command_begin" | "command_end" => {
                let command = event["command_id"]
                    .as_str()
                    .and_then(|id| index.get(id))
                    .map(|index| &mut commands[*index]);
                let Some(command) = command else { continue };
                if dir == "command_begin" {
                    command.waited_ms = event["waited_ms"].as_f64();
                } else {
                    command.end = Some(End {
                        ms: event["ms"].as_f64().unwrap_or_default(),
                        status: event["status"].as_str().unwrap_or_default().to_owned(),
                        reason: event["reason"].as_str().map(marker_text),
                    });
                }
            }
            _ => {}
        }
    }
    commands
}

fn name(command: &Value) -> &str {
    let kind = command["type"].as_str().unwrap_or("unknown command");
    kind.strip_prefix("computer.").unwrap_or(kind)
}

/// All fields of a command on one line, such as `click at 310, 360 button=left`.
fn describe(command: &Value) -> String {
    let mut out = marker_text(name(command));
    let coordinate = |key: &str| {
        let value = &command[key];
        value.as_f64().or_else(|| value["absolute"].as_f64())
    };
    let position = coordinate("x").zip(coordinate("y"));
    if let Some((x, y)) = position {
        let _ = write!(out, " at {x:.0}, {y:.0}");
    }
    if let Some(text) = command["text"].as_str() {
        let _ = write!(out, " \"{}\"", shorten(&marker_text(text), 300));
    }
    for (key, value) in command.as_object().into_iter().flatten() {
        if matches!(key.as_str(), "type" | "text")
            || value.is_null()
            || position.is_some() && matches!(key.as_str(), "x" | "y")
        {
            continue;
        }
        let text = value
            .as_str()
            .map_or_else(|| value.to_string(), marker_text);
        let _ = write!(out, " {key}={}", shorten(&text, 60));
    }
    out
}

fn shorten(text: &str, limit: usize) -> String {
    match text.char_indices().nth(limit) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

fn duration(ms: f64) -> String {
    if ms >= 10_000.0 {
        format!("{:.1} s", ms / 1000.0)
    } else if ms >= 1000.0 {
        format!("{:.2} s", ms / 1000.0)
    } else if ms >= 10.0 {
        format!("{ms:.0} ms")
    } else {
        format!("{ms:.1} ms")
    }
}

/// Nearest-rank median and 95th percentile.
fn spread(values: impl IntoIterator<Item = f64>) -> Option<(usize, f64, f64)> {
    let mut values: Vec<f64> = values.into_iter().collect();
    values.sort_by(f64::total_cmp);
    let rank = |percent: usize| values[(values.len() * percent).div_ceil(100) - 1];
    (!values.is_empty()).then(|| (values.len(), rank(50), rank(95)))
}

fn spread_text(values: impl IntoIterator<Item = f64>, missing: &str) -> String {
    spread(values).map_or_else(
        || format!("not measured ({missing})"),
        |(count, median, p95)| {
            if count == 1 {
                return format!("{} (once)", duration(median));
            }
            format!(
                "median {}, p95 {} (n={count})",
                duration(median),
                duration(p95)
            )
        },
    )
}

/// How often each text occurs, most frequent first.
fn tally<'a>(items: impl IntoIterator<Item = &'a str>) -> Vec<(&'a str, usize)> {
    let mut counts = BTreeMap::new();
    for item in items {
        *counts.entry(item).or_insert(0) += 1;
    }
    let mut counts: Vec<_> = counts.into_iter().collect();
    counts.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    counts
}

/// The first of the sorted times after `at`.
fn next(times: &[f64], at: f64) -> f64 {
    times
        .iter()
        .copied()
        .find(|time| *time > at)
        .unwrap_or(f64::INFINITY)
}

/// Time from each request to the first command after it, unless another request came first.
fn reaction(requests: &[(f64, f64)], commands: &[Command], missing: &str) -> String {
    let measured: Vec<f64> = requests
        .iter()
        .filter_map(|(from, until)| {
            let first = commands
                .iter()
                .filter(|command| !command.wait && command.arrived >= *from)
                .map(|command| command.arrived)
                .min_by(f64::total_cmp)?;
            (first < *until).then_some((first - from) * 1000.0)
        })
        .collect();
    let unanswered = requests.len() - measured.len();
    if measured.is_empty() && unanswered > 0 {
        return "not measured (no command followed)".into();
    }
    let mut text = spread_text(measured, missing);
    if unanswered > 0 {
        let _ = write!(text, ", {unanswered} with no command after it");
    }
    text
}

struct Line {
    ts: f64,
    text: String,
    /// Set for waits, which are merged when they follow each other.
    waited: Option<f64>,
}

struct Report<'a> {
    loaded: &'a Loaded,
    commands: Vec<Command>,
    /// Frames that went out on the network: number, time and milliseconds since the capture began.
    sent: Vec<(u64, f64, f64)>,
    out: String,
}

impl<'a> Report<'a> {
    fn new(loaded: &'a Loaded) -> Self {
        let captured: HashMap<u64, f64> = loaded
            .all("frame")
            .filter_map(|row| Some((row.event["frame"].as_u64()?, row.ts)))
            .collect();
        let sent = loaded
            .all("frame_sent")
            .filter_map(|row| {
                let number = row.event["frame"].as_u64()?;
                Some((number, row.ts, (row.ts - captured.get(&number)?) * 1000.0))
            })
            .collect();
        Self {
            loaded,
            commands: commands(loaded),
            sent,
            out: String::new(),
        }
    }

    fn row(&mut self, label: &str, text: impl AsRef<str>) {
        let _ = writeln!(self.out, "  {label:<26}{}", text.as_ref());
    }

    /// Speech that was followed by silence: when it started, ended and how long that lasted.
    fn speech(&self) -> Vec<(f64, Option<f64>)> {
        let mut speech: Vec<(f64, Option<f64>)> = Vec::new();
        for row in self.loaded.all("speech") {
            match row.event["state"].as_str() {
                Some("started") => speech.push((row.ts, None)),
                Some("ended") => {
                    if let Some(last) = speech.last_mut() {
                        last.1 = Some(row.ts);
                    }
                }
                _ => {}
            }
        }
        speech
    }

    /// When typed requests went out. The first prompt counts from the start of the session.
    fn typed(&self) -> Vec<f64> {
        let connected = self
            .loaded
            .all("in")
            .find(|row| row.event["type"] == "session.created");
        let prompted = self
            .loaded
            .all("start")
            .any(|row| row.event["prompt"].as_str().is_some_and(|p| !p.is_empty()));
        connected
            .filter(|_| prompted)
            .into_iter()
            .chain(
                self.loaded
                    .all("out")
                    .filter(|row| row.event["type"] == "input.text.append"),
            )
            .map(|row| row.ts)
            .collect()
    }

    fn render(mut self) -> String {
        self.header();
        self.summary();
        self.timeline();
        self.out
    }

    fn header(&mut self) {
        let loaded = self.loaded;
        let settings = &loaded.settings;
        let _ = writeln!(self.out, "{}", loaded.dir.display());
        if settings.is_null() {
            let _ = writeln!(self.out, "Settings are missing");
            return;
        }
        let text = |key: &str| settings[key].as_str().unwrap_or("unknown").to_owned();
        let on = |key: &str, label: &str| {
            settings[key]
                .as_bool()
                .unwrap_or(false)
                .then(|| label.to_owned())
        };
        let parts = [
            Some(format!("Freefall {}", text("version"))),
            Some(format!("{} mode", text("mode"))),
            (settings["mode"] != "sandbox").then(|| text("compositor")),
            Some(format!("{} transport", text("transport"))),
            Some(format!(
                "{}x{}",
                settings["screen"]["width"], settings["screen"]["height"]
            )),
            Some(format!("up to {} fps", settings["fps"])),
            Some(format!("reasoning effort {}", text("reasoning_effort"))),
            on("microphone", "microphone on"),
            on("audio_input_file", "audio from a file"),
            on("system_audio", "system audio"),
            on("planner", "planner"),
            on("task_memory", "task memory"),
        ];
        let parts: Vec<String> = parts.into_iter().flatten().collect();
        let _ = writeln!(self.out, "{}", marker_text(&parts.join(" · ")));
    }

    fn summary(&mut self) {
        let loaded = self.loaded;
        let _ = writeln!(self.out, "\nSummary");
        let length = format!(
            "{}, {}",
            duration(loaded.length() * 1000.0),
            loaded.outcome()
        );
        self.row("Length", length);
        self.connection();
        self.frames();
        self.speed_of_reaction();
        self.command_times();
        self.problems();
        self.audio();
        let images = fs::read_dir(loaded.dir.join("frames")).map_or(0, Iterator::count);
        let files = format!(
            "{images} screenshots, {} in total",
            megabytes(size_of(&loaded.dir))
        );
        self.row("Files", files);
        if loaded.broken > 0 {
            self.row("Unreadable lines", loaded.broken.to_string());
        }
        let lost: u64 = loaded
            .all("recording")
            .filter_map(|row| row.event["lost_entries"].as_u64())
            .sum();
        if lost > 0 {
            self.row(
                "Not recorded",
                format!("{lost} events, because the disk was too slow"),
            );
        }
    }

    fn connection(&mut self) {
        let start = self.loaded.start();
        let created = self
            .loaded
            .all("in")
            .find(|row| row.event["type"] == "session.created");
        let mut text = created.map_or_else(
            || "never got a session".to_owned(),
            |row| format!("ready after {}", duration((row.ts - start) * 1000.0)),
        );
        if self.loaded.all("ice").next().is_none() {
            text.push_str(", interruptions not measured");
        } else {
            let (mut lost, mut back, mut down) = (0, 0, false);
            for row in self.loaded.all("ice") {
                match row.event["state"].as_str() {
                    Some("disconnected" | "failed") if !down => {
                        down = true;
                        lost += 1;
                    }
                    Some("connected" | "completed") if down => {
                        down = false;
                        back += 1;
                    }
                    _ => {}
                }
            }
            let _ = match lost {
                0 => write!(text, ", no interruptions"),
                _ => write!(text, ", interrupted {lost} times, came back {back} times"),
            };
        }
        self.row("Connection", text);
    }

    fn frames(&mut self) {
        let loaded = self.loaded;
        let requested = loaded.settings["fps"]
            .as_f64()
            .map_or_else(String::new, |fps| format!(" of {fps} requested"));
        let handed: Vec<&Event> = loaded.all("frame").collect();
        let count = |dir| loaded.all(dir).count();
        let measured = !self.sent.is_empty();
        let times: Vec<f64> = if measured {
            self.sent.iter().map(|(_, at, _)| *at).collect()
        } else {
            handed.iter().map(|row| row.ts).collect()
        };
        let rate = match (times.first(), times.last()) {
            (Some(first), Some(last)) if last > first => format!(
                "{:.1} per second{requested}",
                (times.len() - 1) as f64 / (last - first)
            ),
            _ => "rate not measured (fewer than two frames)".into(),
        };
        let unchanged = handed
            .iter()
            .filter(|row| row.event["unchanged"] == true)
            .count();
        self.row(
            "Frames",
            format!(
                "{rate}, {} {}",
                times.len(),
                if measured { "sent" } else { "handed over" }
            ),
        );
        self.row(
            "",
            format!(
                "{} captured, {unchanged} of them unchanged, {} discarded, {} failed",
                handed.len() + count("frame_dropped"),
                count("frame_dropped"),
                count("frame_failed")
            ),
        );
        let captures = ["frame", "frame_dropped"]
            .into_iter()
            .flat_map(|dir| loaded.all(dir))
            .filter_map(|row| row.event["capture_ms"].as_f64());
        self.row("Capture time", spread_text(captures, "no captures"));
        let age = spread_text(
            self.sent.iter().map(|(_, _, age)| *age),
            "this transport doesn't report when frames go out",
        );
        self.row("Frame age when sent", age);
        let encoding = loaded
            .all("frame_sent")
            .filter_map(|row| row.event["encode_ms"].as_f64());
        let encoding = spread_text(encoding, "this transport doesn't report it");
        self.row("  of that encoding", encoding);
    }

    fn speed_of_reaction(&mut self) {
        let speech = self.speech();
        let typed = self.typed();
        // Any new request ends the wait for an answer to the one before.
        let mut requests: Vec<f64> = speech.iter().map(|(start, _)| *start).collect();
        requests.extend(&typed);
        requests.sort_by(f64::total_cmp);
        let spoken: Vec<(f64, f64)> = speech
            .iter()
            .filter_map(|(_, end)| *end)
            .map(|end| (end, next(&requests, end)))
            .collect();
        let missing = if self.loaded.dir.join("mic.ogg").exists() {
            "no speech was detected"
        } else {
            "no microphone audio was recorded"
        };
        let text = reaction(&spoken, &self.commands, missing);
        self.row("End of speech to command", text);
        if !speech.is_empty() {
            let early = speech
                .iter()
                .filter(|(start, end)| {
                    let end = end.unwrap_or(f64::INFINITY);
                    self.commands
                        .iter()
                        .any(|c| !c.wait && (*start..end).contains(&c.arrived))
                })
                .count();
            let text = format!(
                "{} times, {early} of them with a command before the end",
                speech.len()
            );
            self.row("Speech", text);
        }
        let asked: Vec<(f64, f64)> = typed.iter().map(|at| (*at, next(&requests, *at))).collect();
        let text = reaction(&asked, &self.commands, "nothing was typed");
        self.row("Typed request to command", text);
        let based: Vec<f64> = self
            .commands
            .iter()
            .filter(|command| !command.wait)
            .filter_map(|command| Some((command.arrived - self.frame_for(command)?.1) * 1000.0))
            .collect();
        let text = spread_text(based, "Skydive didn't say which frames it used");
        self.row("Frame to command", text);
    }

    /// Number and sending time of the frame a command was based on.
    fn frame_for(&self, command: &Command) -> Option<(u64, f64)> {
        let seen = command.seen?;
        let after = self.sent.partition_point(|(_, at, _)| *at < seen);
        self.sent[after.saturating_sub(1)..self.sent.len().min(after + 1)]
            .iter()
            .min_by(|(_, a, _), (_, b, _)| (a - seen).abs().total_cmp(&(b - seen).abs()))
            .map(|(number, at, _)| (*number, *at))
    }

    fn command_times(&mut self) {
        let mut kinds: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
        for command in &self.commands {
            if let Some(end) = command.end.as_ref().filter(|end| end.status != "skipped") {
                kinds.entry(&command.kind).or_default().push(end.ms);
            }
        }
        let mut lines: Vec<(String, String)> = kinds
            .into_iter()
            .map(|(kind, times)| (format!("  {kind}"), spread_text(times, "")))
            .collect();
        if lines.is_empty() {
            lines.push((String::new(), "not measured (no command ran)".into()));
        }
        let _ = writeln!(self.out, "  Command time");
        for (label, text) in lines {
            self.row(&label, text);
        }
        let queued = self
            .commands
            .iter()
            .filter_map(|command| command.waited_ms)
            .collect::<Vec<_>>();
        self.row("Wait before running", spread_text(queued, "no command ran"));
    }

    fn problems(&mut self) {
        for (status, label) in [
            ("failed", "Failed commands"),
            ("skipped", "Skipped commands"),
        ] {
            let reasons: Vec<String> = self
                .commands
                .iter()
                .filter_map(|command| {
                    let end = command.end.as_ref().filter(|end| end.status == status)?;
                    let reason = end.reason.as_deref().unwrap_or("no reason given");
                    Some(format!("{}: {reason}", command.kind))
                })
                .collect();
            self.row(label, reasons.len().to_string());
            for (reason, count) in tally(reasons.iter().map(String::as_str)) {
                self.row("", format!("{count}x {reason}"));
            }
        }
        let unfinished = self
            .commands
            .iter()
            .filter(|command| command.end.is_none())
            .count();
        if unfinished > 0 {
            self.row("Unfinished commands", unfinished.to_string());
        }
    }

    fn audio(&mut self) {
        let files: Vec<&str> = ["mic.ogg", "system-audio.ogg"]
            .into_iter()
            .filter(|name| self.loaded.dir.join(name).exists())
            .collect();
        let gaps: Vec<(&str, f64)> = self
            .loaded
            .all("audio_gap")
            .map(|row| {
                (
                    gap_reason(&row.event),
                    row.event["ms"].as_f64().unwrap_or_default(),
                )
            })
            .collect();
        let text = if files.is_empty() {
            "not recorded (no audio was sent, or the browser sent it)".into()
        } else {
            format!("{}, {} gaps", files.join(" and "), gaps.len())
        };
        self.row("Audio", text);
        let loaded = self.loaded;
        for stopped in loaded.all("audio_stopped") {
            let text = format!(
                "STOPPED EARLY at {:.2}, later speech and gaps are missing",
                stopped.ts - loaded.start()
            );
            self.row("", text);
        }
        for (reason, count) in tally(gaps.iter().map(|(reason, _)| *reason)) {
            let total: f64 = gaps
                .iter()
                .filter(|(other, _)| *other == reason)
                .map(|(_, ms)| ms)
                .sum();
            self.row(
                "",
                format!("{count}x {reason}, {} in total", duration(total)),
            );
        }
    }

    fn timeline(&mut self) {
        let start = self.loaded.start();
        let mut lines = Vec::new();
        for command in &self.commands {
            lines.push(self.command_line(command));
        }
        self.slow_frames(&mut lines);
        for event in &self.loaded.events {
            if let Some(text) = describe_event(event, &self.commands, start) {
                lines.push(Line {
                    ts: event.ts,
                    text,
                    waited: None,
                });
            }
        }
        lines.sort_by(|a, b| a.ts.total_cmp(&b.ts));
        let _ = writeln!(self.out, "\nTimeline (seconds since the start)");
        let mut lines = lines.into_iter().peekable();
        while let Some(mut line) = lines.next() {
            if let Some(mut total) = line.waited {
                let mut count = 1;
                while let Some(next) = lines.next_if(|next| next.waited.is_some()) {
                    total += next.waited.unwrap_or_default();
                    count += 1;
                }
                if count > 1 {
                    line.text =
                        format!("Skydive waited {count} times, {} in total", duration(total));
                }
            }
            let _ = writeln!(self.out, "{:8.2}  {}", line.ts - start, line.text);
        }
    }

    fn command_line(&self, command: &Command) -> Line {
        let mut text = format!("Skydive: {}", command.summary);
        let mut waited = None;
        match &command.end {
            None if command.waited_ms.is_some() => text.push_str(" -> started, never finished"),
            None => text.push_str(" -> never started"),
            Some(end) => {
                let _ = match end.status.as_str() {
                    "succeeded" => write!(text, " -> done in {}", duration(end.ms)),
                    status => write!(
                        text,
                        " -> {} after {}: {}",
                        status.to_uppercase(),
                        duration(end.ms),
                        end.reason.as_deref().unwrap_or("no reason given")
                    ),
                };
                if command.wait && end.status == "succeeded" {
                    waited = Some(end.ms);
                }
            }
        }
        let mut notes = Vec::new();
        let streamed = (command.ready - command.arrived) * 1000.0;
        if streamed >= 50.0 {
            notes.push(format!("took {} to arrive", duration(streamed)));
        }
        if let Some(ms) = command.waited_ms.filter(|ms| *ms >= 50.0) {
            notes.push(format!("waited {} for its turn", duration(ms)));
        }
        if let Some((number, at)) = self.frame_for(command) {
            let ms = (command.arrived - at) * 1000.0;
            notes.push(format!(
                "based on frame {number} from {} before",
                duration(ms)
            ));
        }
        if !notes.is_empty() {
            let _ = write!(text, " ({})", notes.join(", "));
        }
        Line {
            ts: command.arrived,
            text,
            waited,
        }
    }

    /// Runs of slow captures, and pauses in which no frame went out.
    fn slow_frames(&self, lines: &mut Vec<Line>) {
        let mut run: Option<(f64, usize, f64)> = None;
        let mut finish = |run: Option<(f64, usize, f64)>| {
            if let Some((ts, count, worst)) = run {
                let text = match count {
                    1 => format!("Slow capture: {}", duration(worst)),
                    _ => format!("{count} slow captures in a row, up to {}", duration(worst)),
                };
                lines.push(Line {
                    ts,
                    text,
                    waited: None,
                });
            }
        };
        let captures = || {
            self.loaded
                .all("frame")
                .filter_map(|row| Some((row.ts, row.event["capture_ms"].as_f64()?)))
        };
        let median = spread(captures().map(|(_, ms)| ms)).map_or(0.0, |(_, median, _)| median);
        let slow = SLOW_CAPTURE_MS.max(median * 2.0);
        for (ts, ms) in captures() {
            if ms < slow {
                finish(run.take());
            } else {
                let (_, count, worst) = run.get_or_insert((ts, 0, 0.0));
                *count += 1;
                *worst = worst.max(ms);
            }
        }
        finish(run);
        for pair in self.sent.windows(2) {
            let pause = pair[1].1 - pair[0].1;
            if pause >= FRAME_GAP_SECONDS {
                lines.push(Line {
                    ts: pair[0].1,
                    text: format!("No frame was sent for {}", duration(pause * 1000.0)),
                    waited: None,
                });
            }
        }
    }
}

fn gap_reason(event: &Value) -> &str {
    match event["reason"].as_str().unwrap_or("unknown reason") {
        "sent_late" => "sent late",
        "skipped_to_catch_up" => "skipped to catch up",
        "source_silent" => "the device delivered nothing",
        other => other,
    }
}

/// The timeline text for everything except commands and frames.
fn describe_event(
    Event { ts, dir, event }: &Event,
    commands: &[Command],
    start: f64,
) -> Option<String> {
    let text = |key: &str| marker_text(event[key].as_str().unwrap_or_default());
    let quoted =
        |who: &str, value: String| (!value.is_empty()).then(|| format!("{who}: \"{value}\""));
    match dir.as_str() {
        "start" => quoted("Prompt", text("prompt")),
        "out" if event["type"] == "input.text.append" => quoted("Typed", text("text")),
        "in" => match event["type"].as_str()? {
            "computer.commands" | "telemetry.frame" | "input.accepted" => None,
            "session.created" => Some("Connected to Skydive".into()),
            "computer.label.updated" => {
                let label = ["title", "text", "label"]
                    .iter()
                    .find_map(|key| event[*key].as_str());
                quoted("Skydive status", marker_text(label?))
            }
            "error" => Some(format!(
                "Service error: {}",
                marker_text(&event["error"].to_string())
            )),
            kind => {
                let mut rest = event.clone();
                if let Some(fields) = rest.as_object_mut() {
                    fields.retain(|key, _| !matches!(key.as_str(), "type" | "event_id"));
                }
                Some(format!(
                    "Received {} {}",
                    marker_text(kind),
                    shorten(&marker_text(&rest.to_string()), 200)
                ))
            }
        },
        "speech" => {
            let place = event["audio_ms"].as_f64().map_or_else(String::new, |ms| {
                format!(" (mic.ogg at {:.2} s)", ms / 1000.0)
            });
            Some(match event["state"].as_str()? {
                "started" => format!("Started speaking{place}"),
                "ended" => format!("Stopped speaking{place}"),
                _ => "Still speaking when the audio ended".into(),
            })
        }
        "audio_gap" => Some(format!(
            "Audio gap of {}: {}",
            duration(event["ms"].as_f64().unwrap_or_default()),
            gap_reason(event)
        )),
        "image" => {
            let file = event["file"]
                .as_str()
                .map_or_else(|| format!("not saved, {}", text("error")), marker_text);
            let what = match event["why"].as_str()? {
                "before" => "Screen Skydive saw".to_owned(),
                "latest" => "Latest screen sent, Skydive didn't say which one it used".to_owned(),
                "after" => {
                    let command = commands.iter().find(|c| event["command_id"] == *c.id)?;
                    let at = command.arrived - start;
                    format!("Screen after the {} from {at:.2}", command.kind)
                }
                _ => "Screen".to_owned(),
            };
            // An unchanged screen is saved once, under the number of its first saved frame.
            let frame = event["frame"].as_u64().unwrap_or_default();
            let unchanged = if event["file"].is_string() && !file.contains(&format!("{frame:06}")) {
                format!(" (unchanged up to frame {frame})")
            } else {
                String::new()
            };
            Some(format!("  {what}: {file}{unchanged}"))
        }
        "audio_stopped" => Some(text("error")),
        "frame_failed" => Some(format!(
            "Capture failed after {}: {}",
            duration(event["capture_ms"].as_f64().unwrap_or_default()),
            text("error")
        )),
        "ice" => Some(format!("Network: {}", text("state"))),
        "ui" => {
            let message = text("message");
            // Commands have their own lines, and the summary covers the statistics.
            let known = ["[RTC] Sent", "[STATS]", "[SKYDIVE", "Skipped "]
                .iter()
                .any(|start| message.starts_with(start));
            (!known).then_some(message)
        }
        "confirm_prompt" => Some(format!("Asked for confirmation: \"{}\"", text("title"))),
        "confirm_result" => Some(format!("Confirmation {}", text("outcome"))),
        "action" => Some(format!("Ran the action {}", text("name"))),
        "planner" => Some(format!(
            "Planner: {} {}",
            text("tool"),
            shorten(&text("text"), 200)
        )),
        "recording" => Some(format!(
            "{} events are missing here, because the disk was too slow",
            event["lost_entries"]
        )),
        "closed" => Some(match event["error"].as_str() {
            Some(error) => format!("Session ended with an error: {}", marker_text(error)),
            None => format!("Session ended after {}", duration((ts - start) * 1000.0)),
        }),
        _ => None,
    }
}

fn size_of(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(meta) if meta.is_dir() => size_of(&entry.path()),
            Ok(meta) => meta.len(),
            Err(_) => 0,
        })
        .sum()
}

fn megabytes(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1_000_000.0)
}

/// IDs of all recordings, oldest first.
fn ids(sessions: &Path) -> Vec<String> {
    let mut ids: Vec<String> = fs::read_dir(sessions)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|id| started_at(id).is_some())
        .collect();
    ids.sort_by_cached_key(|id| (started_at(id), id.len(), id.clone()));
    ids
}

fn find(sessions: &Path, wanted: &str) -> Result<PathBuf> {
    let ids = ids(sessions);
    let matches: Vec<&String> = match wanted {
        "latest" => ids.last().into_iter().collect(),
        _ => match ids.iter().find(|id| *id == wanted) {
            Some(id) => vec![id],
            None => ids.iter().filter(|id| id.starts_with(wanted)).collect(),
        },
    };
    match matches.as_slice() {
        [id] => Ok(sessions.join(id)),
        [] if ids.is_empty() => bail!(
            "No recordings in {}. Set record_sessions = true in config.toml or use --record-sessions",
            sessions.display()
        ),
        [] => bail!("No recording {wanted}. Run freefall --sessions for a list"),
        _ => bail!(
            "{} recordings start with {wanted}. Use a longer ID",
            matches.len()
        ),
    }
}

fn ago(seconds: f64) -> String {
    match seconds as u64 {
        0..60 => "just now".into(),
        seconds @ 60..3600 => format!("{} min ago", seconds / 60),
        seconds @ 3600..86_400 => format!("{} h ago", seconds / 3600),
        seconds => format!("{} d ago", seconds / 86_400),
    }
}

/// Prints all recordings, oldest first.
pub fn list() -> Result<()> {
    let sessions = sessions_dir()?;
    let ids = ids(&sessions);
    if ids.is_empty() {
        println!("No recordings in {}", sessions.display());
        return Ok(());
    }
    println!(
        "{:<24}{:<13}{:>9}{:>10}  {:<9}RESULT",
        "ID (UTC)", "STARTED", "LENGTH", "SIZE", "MODE"
    );
    for id in &ids {
        let dir = sessions.join(id);
        let started = started_at(id).unwrap_or_default() as f64;
        let (length, mode, outcome) = Loaded::read(&dir).map_or_else(
            |_| {
                (
                    "unknown".into(),
                    "unknown".into(),
                    "no events recorded".into(),
                )
            },
            |loaded| {
                (
                    duration(loaded.length() * 1000.0),
                    loaded.settings["mode"]
                        .as_str()
                        .unwrap_or("unknown")
                        .to_owned(),
                    loaded.outcome(),
                )
            },
        );
        println!(
            "{id:<24}{:<13}{length:>9}{:>10}  {mode:<9}{outcome}",
            ago(unix_now() - started),
            megabytes(size_of(&dir)),
        );
    }
    println!("\nRead one with freefall --review ID");
    Ok(())
}

/// Prints the summary and timeline of a recording by ID, the start of an ID or `latest`.
pub fn review(id: &str) -> Result<()> {
    let loaded = Loaded::read(&find(&sessions_dir()?, id)?)?;
    print!("{}", Report::new(&loaded).render());
    Ok(())
}

/// The text of `freefall --review` for one folder.
#[cfg(test)]
pub(super) fn report(dir: &Path) -> Result<String> {
    Ok(Report::new(&Loaded::read(dir)?).render())
}
