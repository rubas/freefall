//! Keeps the audio of a recorded session and notes when speech started and ended.
//! A thread does the disk work and the detection, so sending never waits for it.
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use rtc::media::io::{Writer as _, ogg_writer::OggWriter};
use rtc::rtp::{self, header::Header};
use serde_json::{Value, json};
use tokio_util::task::task_tracker::TaskTrackerToken;

use super::{FRAME, PERIOD, Source};
use crate::send;

/// How long the end of a session waits for the last audio to be saved.
pub const FINISH: Duration = Duration::from_secs(1);
/// Ten seconds of audio.
const QUEUED_PACKETS: usize = 500;
/// 60 ms of voice in a row starts speech, and 600 ms without any ends it.
const SPEECH_FRAMES: u64 = 3;
const PAUSE_FRAMES: u64 = 30;
/// Sending is late once a 20 ms packet takes three times as long.
const LATE: Duration = Duration::from_millis(60);

/// Running totals of 20 ms frames the audio source did not deliver, and of frames
/// that were skipped to catch up.
#[derive(Clone, Copy, Default)]
pub struct Holes {
    pub missing: u64,
    pub skipped: u64,
}

struct Sent {
    at: f64,
    late: Option<Duration>,
    voice: [i16; FRAME],
    opus: Bytes,
    holes: Holes,
}

/// Follows one audio source while it is being sent.
pub struct Tap {
    queue: Option<SyncSender<Sent>>,
    previous: Option<Instant>,
}

impl Tap {
    /// Returns nothing for silence. The thread holds `token` until the file is complete.
    pub fn open(dir: &Path, source: &Source, token: TaskTrackerToken) -> Option<Self> {
        let (name, speech) = match source {
            Source::Silent => return None,
            #[cfg(any(target_os = "linux", windows))]
            Source::Monitor => ("system-audio.ogg", false),
            _ => ("mic.ogg", true),
        };
        let (queue, packets) = sync_channel(QUEUED_PACKETS);
        let path = dir.join(name);
        let started = std::thread::Builder::new()
            .name("audio-recording".into())
            .spawn(move || {
                let _token = token;
                if let Err(e) = create(&path).and_then(|file| write(file, &packets, speech, send)) {
                    failed(&e);
                }
            });
        if let Err(e) = started {
            failed(&e.into());
            return None;
        }
        Some(Self {
            queue: Some(queue),
            previous: None,
        })
    }

    pub fn sent(&mut self, voice: [i16; FRAME], opus: Bytes, holes: Holes) {
        let now = Instant::now();
        let since = self.previous.replace(now).map(|at| now - at);
        let packet = Sent {
            at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64(),
            late: since
                .filter(|since| *since > LATE)
                .map(|since| since - PERIOD),
            voice,
            opus,
            holes,
        };
        let Some(queue) = &self.queue else { return };
        if let Err(TrySendError::Full(_)) = queue.try_send(packet) {
            failed(&anyhow::anyhow!("The disk is too slow for the audio"));
            self.queue = None;
        }
    }
}

fn failed(error: &anyhow::Error) {
    send(
        json!({"kind": "recording_failed", "message": format!("Audio recording stopped: {error:#}")}),
    );
}

fn create(path: &Path) -> Result<OggWriter<File>> {
    let mut open = OpenOptions::new();
    open.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.mode(0o600);
    }
    let file = open
        .open(path)
        .with_context(|| format!("Creating {}", path.display()))?;
    Ok(OggWriter::new(file, super::SPEC.sample_rate, 1)?)
}

fn write<W: std::io::Write>(
    mut file: OggWriter<W>,
    packets: &Receiver<Sent>,
    speech: bool,
    emit: impl Fn(Value),
) -> Result<()> {
    #[cfg(any(target_os = "linux", windows))]
    let mut detector = Box::<super::SpeechDetector>::default();
    let mut talk = Speech::default();
    let mut gaps = Gaps::default();
    let mut at = 0.0;
    for (count, packet) in (0u64..).zip(packets) {
        at = packet.at;
        // Each packet is a complete page, so a crash leaves a playable file.
        file.write_rtp(&rtp::Packet {
            header: Header {
                timestamp: (count as u32)
                    .wrapping_mul(FRAME as u32)
                    .wrapping_add(FRAME as u32),
                ..Default::default()
            },
            payload: packet.opus,
        })?;
        #[cfg(any(target_os = "linux", windows))]
        let voiced = speech && detector.detect(&packet.voice, false);
        #[cfg(not(any(target_os = "linux", windows)))]
        let voiced = false;
        if let Some(event) = talk.push(voiced, at, count) {
            emit(event);
        }
        gaps.push(at, count, packet.late, packet.holes, &emit);
    }
    gaps.close(&emit);
    if let Some(event) = talk.close(at) {
        emit(event);
    }
    Ok(())
}

fn length_ms(frames: u64) -> u64 {
    frames * PERIOD.as_millis() as u64
}

/// Position in the audio file. Players skip the first 80 ms, as the header says.
fn position_ms(frame: u64) -> u64 {
    length_ms(frame).saturating_sub(80)
}

/// Packets are dated when they are sent, because a stall can put any time between two of them.
#[derive(Default)]
struct Speech {
    voiced: u64,
    silent: u64,
    talking: bool,
    /// Time and number of the first and last packet with voice.
    first: (f64, u64),
    last: (f64, u64),
}

impl Speech {
    fn push(&mut self, voiced: bool, at: f64, frame: u64) -> Option<Value> {
        if voiced {
            if self.voiced == 0 {
                self.first = (at, frame);
            }
            self.last = (at, frame);
            self.voiced += 1;
            self.silent = 0;
        } else {
            self.silent += 1;
            if !self.talking {
                self.voiced = 0;
            }
        }
        if !self.talking && self.voiced >= SPEECH_FRAMES {
            self.talking = true;
            let (at, frame) = self.first;
            return Some(event("started", at, frame));
        }
        if self.talking && self.silent >= PAUSE_FRAMES {
            self.talking = false;
            self.voiced = 0;
            let (at, frame) = self.last;
            return Some(event("ended", at + PERIOD.as_secs_f64(), frame + 1));
        }
        None
    }

    fn close(self, at: f64) -> Option<Value> {
        self.talking
            .then(|| json!({"kind": "speech", "state": "cut_off", "at": at}))
    }
}

fn event(state: &str, at: f64, frame: u64) -> Value {
    json!({"kind": "speech", "state": state, "at": at, "audio_ms": position_ms(frame)})
}

#[derive(Default)]
struct Gaps {
    holes: Holes,
    /// Start time, position and number of missing frames in a row.
    silence: Option<(f64, u64, u64)>,
}

impl Gaps {
    fn push(
        &mut self,
        at: f64,
        frame: u64,
        late: Option<Duration>,
        holes: Holes,
        emit: &impl Fn(Value),
    ) {
        if let Some(late) = late {
            gap(emit, at, frame, late.as_millis() as u64, "sent_late");
        }
        if holes.skipped > self.holes.skipped {
            let skipped = holes.skipped - self.holes.skipped;
            gap(emit, at, frame, length_ms(skipped), "skipped_to_catch_up");
        }
        if holes.missing > self.holes.missing {
            let (_, _, frames) = self.silence.get_or_insert((at, frame, 0));
            *frames += 1;
        } else {
            self.close(emit);
        }
        self.holes = holes;
    }

    fn close(&mut self, emit: &impl Fn(Value)) {
        if let Some((at, frame, frames)) = self.silence.take() {
            gap(emit, at, frame, length_ms(frames), "source_silent");
        }
    }
}

fn gap(emit: &impl Fn(Value), at: f64, frame: u64, ms: u64, reason: &str) {
    emit(json!({
        "kind": "audio_gap", "at": at, "ms": ms, "reason": reason, "audio_ms": position_ms(frame),
    }));
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::io::{Cursor, Seek, SeekFrom};

    use rtc::media::io::ogg_reader::OggReader;

    use super::*;

    #[test]
    fn speech_is_dated_back_to_when_it_started_and_ended() {
        let mut speech = Speech::default();
        let mut events = Vec::new();
        // A click, then 1 s of voice with a short pause. Sending stalls for 1 s right after it.
        let voiced =
            |frame: u64| frame == 5 || (50..80).contains(&frame) || (90..100).contains(&frame);
        for frame in 0..200 {
            let stall = if frame >= 100 { 1.0 } else { 0.0 };
            events.extend(speech.push(voiced(frame), frame as f64 * 0.02 + stall, frame));
        }
        let seen: Vec<_> = events
            .iter()
            .map(|e| {
                let at = (e["at"].as_f64().unwrap() * 1000.0).round();
                (
                    e["state"].as_str().unwrap(),
                    e["audio_ms"].as_u64().unwrap(),
                    at,
                )
            })
            .collect();
        assert_eq!(seen, [("started", 920, 1000.0), ("ended", 1920, 2000.0)]);
        assert!(speech.close(4.0).is_none());
    }

    #[test]
    fn audio_is_playable_and_missing_frames_become_one_gap() -> Result<()> {
        let (queue, packets) = sync_channel(20);
        for frame in 0..10u64 {
            queue.send(Sent {
                at: frame as f64,
                late: (frame == 8).then_some(Duration::from_millis(90)),
                voice: [0; FRAME],
                opus: Bytes::from_static(&[0xf8, 0xff, 0xfe]),
                holes: Holes {
                    missing: frame.clamp(2, 5) - 2,
                    skipped: 0,
                },
            })?;
        }
        drop(queue);
        let events = RefCell::new(Vec::new());
        let mut file = tempfile::tempfile()?;
        write(
            OggWriter::new(file.try_clone()?, super::super::SPEC.sample_rate, 1)?,
            &packets,
            true,
            |event| events.borrow_mut().push(event),
        )?;
        let gaps: Vec<_> = events
            .borrow()
            .iter()
            .map(|e| (e["reason"].as_str().unwrap().to_owned(), e["ms"].as_u64()))
            .collect();
        assert_eq!(
            gaps,
            [
                ("source_silent".to_owned(), Some(60)),
                ("sent_late".to_owned(), Some(90))
            ]
        );
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut file, &mut bytes)?;
        let (mut reader, header) = OggReader::new(Cursor::new(bytes), true)?;
        assert_eq!(header.sample_rate, 48_000);
        let mut pages = 0;
        while reader.parse_next_page().is_ok() {
            pages += 1;
        }
        // The comment page and one page for each packet.
        assert_eq!(pages, 11);
        Ok(())
    }
}
