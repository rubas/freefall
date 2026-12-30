//! Keeps the audio of a recorded session and notes when speech started and ended.
//! A thread does the disk work and the detection, so sending never waits for it.
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use rtc::media::io::{Writer as _, ogg_writer::OggWriter};
use rtc::rtp::{self, header::Header};
use serde_json::{Value, json};

use super::{FRAME, PERIOD, Source};
use crate::send;

const FRAME_SECONDS: f64 = 0.02;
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
    thread: Option<JoinHandle<()>>,
    previous: Option<Instant>,
}

impl Tap {
    /// Returns nothing for silence and when the file can't be created, which is reported.
    pub fn open(dir: &Path, source: &Source) -> Option<Self> {
        let (name, speech) = match source {
            Source::Silent => return None,
            #[cfg(any(target_os = "linux", windows))]
            Source::Monitor => ("system-audio.ogg", false),
            _ => ("mic.ogg", true),
        };
        let (queue, packets) = sync_channel(QUEUED_PACKETS);
        let started = create(&dir.join(name)).and_then(|file| {
            std::thread::Builder::new()
                .name("audio-recording".into())
                .spawn(move || {
                    if let Err(e) = write(file, &packets, speech, send) {
                        failed(&e);
                    }
                })
                .context("Starting the audio recording")
        });
        match started {
            Ok(thread) => Some(Self {
                queue: Some(queue),
                thread: Some(thread),
                previous: None,
            }),
            Err(e) => {
                failed(&e);
                None
            }
        }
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

impl Drop for Tap {
    fn drop(&mut self) {
        drop(self.queue.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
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

/// Position in the audio file.
fn position_ms(frame: u64) -> u64 {
    frame * 20
}

#[derive(Default)]
struct Speech {
    voiced: u64,
    silent: u64,
    talking: bool,
}

impl Speech {
    fn push(&mut self, voiced: bool, at: f64, frame: u64) -> Option<Value> {
        if voiced {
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
            return Some(event("started", at, frame, SPEECH_FRAMES - 1));
        }
        if self.talking && self.silent >= PAUSE_FRAMES {
            self.talking = false;
            self.voiced = 0;
            return Some(event("ended", at, frame, self.silent - 1));
        }
        None
    }

    fn close(self, at: f64) -> Option<Value> {
        self.talking
            .then(|| json!({"kind": "speech", "state": "cut_off", "at": at}))
    }
}

/// An event that is noticed `ago` frames after it happened.
fn event(state: &str, at: f64, frame: u64, ago: u64) -> Value {
    json!({
        "kind": "speech", "state": state,
        "at": at - ago as f64 * FRAME_SECONDS,
        "audio_ms": position_ms(frame - ago),
    })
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
            gap(emit, at, frame, position_ms(skipped), "skipped_to_catch_up");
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
            gap(emit, at, frame, position_ms(frames), "source_silent");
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
        // A click, 1 s of voice with a short pause, then silence.
        let voiced =
            |frame: u64| frame == 5 || (50..80).contains(&frame) || (90..100).contains(&frame);
        for frame in 0..200 {
            events.extend(speech.push(voiced(frame), frame as f64 * FRAME_SECONDS, frame));
        }
        let seen: Vec<_> = events
            .iter()
            .map(|e| {
                (
                    e["state"].as_str().unwrap(),
                    e["audio_ms"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(seen, [("started", 1000), ("ended", 2000)]);
        assert!((events[1]["at"].as_f64().unwrap() - 2.0).abs() < 1e-6);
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
