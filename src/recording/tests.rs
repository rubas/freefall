use clap::Parser;

use super::*;
use crate::{
    auth::AuthSource,
    backend::Backend,
    protocol::Trace,
    session::{self, Packet},
};

const TOKEN: &str = "opaque-access-token-0123456789";
const ACCOUNT: &str = "b7c1f0de-account-4711";

fn open(root: &Path) -> Result<(PathBuf, Recording)> {
    let dir = create_folder(&root.join("sessions"), SystemTime::now())?;
    let events = create_file(&dir.join("events.jsonl"))?;
    let recording = Recording::launch(dir.clone(), events, Notice::default(), true);
    Ok((dir, recording))
}

fn picture(shade: u8) -> VideoFrame {
    VideoFrame::rgb24(64, 32, vec![shade; 64 * 32 * 3]).unwrap()
}

fn show(recording: &Recording, frame: VideoFrame) {
    recording
        .captured(Instant::now(), &Ok(Some(frame)))
        .unwrap()
        .written();
}

fn events(dir: &Path) -> Result<Vec<Value>> {
    fs::read_to_string(dir.join("events.jsonl"))?
        .lines()
        .map(|line| Ok(serde_json::from_str(line)?))
        .collect()
}

#[tokio::test]
async fn recordings_never_contain_tokens_or_account_ids() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (dir, recording) = open(root.path())?;
    let opts = Options::parse_from(["freefall"]);
    let screen = Screen {
        width: 1280,
        height: 720,
        ink: true,
    };
    write_settings(&dir, &opts, screen, SystemTime::now())?;
    let mut trace = Trace::default();
    trace.recording = recording.clone();
    let jwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyLTEyMyJ9.c2lnbmF0dXJl";
    trace.recording.redact(&Credentials::new(
        TOKEN,
        Some(ACCOUNT.into()),
        AuthSource::Env,
    ));
    trace.record(
        "in",
        &json!({"type": "session.created", "session": {
            "account_id": "other-account", "user": {"user_id": "user-123", "email": "a@example.com"},
            "note": format!("account {ACCOUNT}")
        }}),
    );
    session::log(
        &trace,
        "[SKYDIVE] session.created {\"account_id\":\"other-account\",\"us",
    );
    session::log(
        &trace,
        &format!("Authorization: Bearer {TOKEN}, then {jwt}"),
    );
    recording
        .finish(&Err(anyhow::anyhow!("HTTP 401 for {ACCOUNT} with {TOKEN}")))
        .await;
    let written = fs::read_to_string(dir.join("events.jsonl"))?
        + &fs::read_to_string(dir.join("settings.json"))?;
    for secret in [
        TOKEN,
        ACCOUNT,
        jwt,
        "eyJ",
        "other-account",
        "user-123",
        "a@example.com",
    ] {
        assert!(!written.contains(secret), "{secret} in {written}");
    }
    assert_eq!(events(&dir)?.len(), 3);
    assert!(!review::report(&dir)?.contains(ACCOUNT));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn recordings_are_private_to_the_user() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir()?;
    let (dir, recording) = open(root.path())?;
    show(&recording, picture(1));
    recording.finish(&Ok(())).await;
    let mode = |path: PathBuf| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(root.path().join("sessions")), 0o700);
    assert_eq!(mode(dir.clone()), 0o700);
    assert_eq!(mode(dir.join("frames")), 0o700);
    assert_eq!(mode(dir.join("events.jsonl")), 0o600);
    assert_eq!(mode(dir.join("frames/000001.jpg")), 0o600);
    Ok(())
}

#[tokio::test]
async fn a_batch_keeps_the_frame_it_was_based_on_and_the_result() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (dir, recording) = open(root.path())?;
    let base = unix_now();
    for number in 1..=4u8 {
        show(&recording, picture(number * 50));
        if number == 4 {
            break; // Never went out.
        }
        recording.worker_event(&json!({
            "kind": "frame_sent", "frame": number, "bytes": 900, "encode_ms": 4.0,
            "at": base + f64::from(number),
        }));
    }
    let batch = |ts: f64, id: &str, kind: &str, seen: f64| {
        let ntp = (seen > 0.0).then_some((seen * 1000.0 + NTP_EPOCH_MS) as u64);
        let event = json!({"type": "computer.commands", "updates": [{
            "op": "ready", "command_id": id, "input_video_capture_ntp_ms": ntp.unwrap_or(0),
            "command": {"type": kind, "x": 1, "y": 2}
        }]});
        recording.event(ts, "in", &event);
    };
    let end = |id: &str| {
        let event = json!({"command_id": id, "ms": 1.0, "status": "succeeded"});
        recording.event(unix_now() - 1.0, "command_end", &event);
    };
    batch(base + 4.3, "sleep", "computer.sleep", 0.0);
    batch(base + 4.5, "a", "computer.click", base + 2.1);
    batch(base + 4.6, "b", "computer.scroll", 0.0);
    // The end of the sleep says nothing about the click after it.
    end("sleep");
    show(&recording, picture(220));
    end("a");
    show(&recording, picture(250));
    recording.finish(&Ok(())).await;
    let images: Vec<_> = events(&dir)?
        .into_iter()
        .filter(|row| row["dir"] == "image")
        .map(|row| {
            let event = &row["event"];
            assert!(dir.join(event["file"].as_str().unwrap()).exists());
            format!("{} {}", event["why"].as_str().unwrap(), event["frame"])
        })
        .collect();
    assert_eq!(images, ["sample 1", "before 2", "latest 3", "after 6"]);
    let report = review::report(&dir)?;
    for expected in [
        "based on frame 2 from 2.50 s before",
        "Screen after the click",
    ] {
        assert!(
            report.contains(expected),
            "missing {expected:?} in\n{report}"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn a_stuck_disk_never_blocks_the_session() -> Result<()> {
    let root = tempfile::tempdir()?;
    let dir = create_folder(root.path(), SystemTime::now())?;
    // Writing blocks once the pipe is full, until someone reads it.
    let (mut disk, file) = std::io::pipe()?;
    let file = File::from(std::os::fd::OwnedFd::from(file));
    let recording = Recording::launch(dir, file, Notice::default(), true);
    let began = Instant::now();
    let total = QUEUED_ENTRIES as u64 + 5000;
    for number in 0..total {
        recording.event(1.0, "ui", &json!({"message": number}));
    }
    assert!(began.elapsed() < Duration::from_secs(5));
    let reader = std::thread::spawn(move || std::io::read_to_string(&mut disk));
    recording.finish(&Ok(())).await;
    drop(recording);
    let text = reader.join().unwrap()?;
    let rows: Vec<Value> = text
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let written = rows.iter().filter(|row| row["dir"] == "ui").count() as u64;
    let lost: u64 = rows
        .iter()
        .filter_map(|row| row["event"]["lost_entries"].as_u64())
        .sum();
    assert!(lost > 0);
    assert_eq!(written + lost, total);
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_full_disk_is_reported_once_and_ends_only_the_recording() -> Result<()> {
    let root = tempfile::tempdir()?;
    let dir = create_folder(root.path(), SystemTime::now())?;
    let (observer, mut told) = tokio::sync::mpsc::unbounded_channel();
    let notice = Notice {
        observer: Some(observer),
        ..Default::default()
    };
    let full = OpenOptions::new().write(true).open("/dev/full")?;
    create_file(&dir.join("events.jsonl"))?;
    let recording = Recording::launch(dir.clone(), full, notice, true);
    recording.event(1.0, "ui", &json!({"message": "one"}));
    let Some(SessionEvent::Log(message)) = told.recv().await else {
        panic!("expected a notice");
    };
    assert!(message.contains("No space left on device"), "{message}");
    assert!(message.contains("The session continues"), "{message}");
    recording.event(2.0, "ui", &json!({"message": "two"}));
    show(&recording, picture(1));
    assert!(recording.worker_event(&json!({"kind": "recording_failed", "message": "audio"})));
    recording.finish(&Ok(())).await;
    assert!(told.try_recv().is_err());
    let report = review::report(&dir)?;
    assert!(report.contains("RECORDING STOPPED EARLY: "), "{report}");
    Ok(())
}

#[tokio::test]
async fn a_real_session_records_command_times_failures_and_skips() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (dir, recording) = open(root.path())?;
    let opts = Options::parse_from(["freefall", "--no-mic"]);
    let mut trace = Trace::default();
    trace.recording = recording.clone();
    let mut backend = Backend::open(&opts).await?;
    let (session, incoming, mut peer) = session::pair(&opts, &trace, &backend.capture);
    let send = |event: Value| {
        let packet = json!({"kind": "dc_recv", "raw": event.to_string()});
        peer.incoming.send(packet)
    };
    let driver = async {
        send(json!({"type": "session.created"})).await?;
        let Some(Packet::Frame(_, delivery)) = peer.outgoing.recv().await else {
            anyhow::bail!("expected a frame");
        };
        delivery
            .transmit(async { Ok::<_, anyhow::Error>(()) })
            .await?;
        send(json!({"type": "computer.commands", "updates": [
            {"op": "ready", "command_id": "a", "command": {"type": "computer.click", "x": 310, "y": 360}},
            {"op": "ready", "command_id": "b", "command": {"type": "computer.scroll", "x": 1, "y": 1}},
            {"op": "ready", "command_id": "c", "command": {"type": "computer.text", "text": "hi"}}
        ]}))
        .await?;
        loop {
            match peer.outgoing.recv().await {
                Some(Packet::Json(packet)) if packet["kind"] == "dc_send" => break,
                Some(_) => {}
                None => anyhow::bail!("peer closed"),
            }
        }
        peer.incoming.send(json!({"kind": "dc_closed"})).await
    };
    let result = tokio::try_join!(session.run(&mut backend, incoming), driver).map(|_| ());
    recording.finish(&result).await;
    result?;
    let ended: Vec<_> = events(&dir)?
        .into_iter()
        .filter(|row| row["dir"] == "command_end")
        .map(|row| row["event"]["status"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ended, ["succeeded", "failed", "skipped"]);
    let report = review::report(&dir)?;
    for expected in [
        "ended normally",
        "click at 310, 360 -> done in",
        "Failed commands           1",
        "1x scroll: Unsupported sandbox command: computer.scroll",
        "1x text: Skipped after failed command in batch",
        "text \"hi\" -> SKIPPED",
    ] {
        assert!(
            report.contains(expected),
            "missing {expected:?} in\n{report}"
        );
    }
    Ok(())
}

#[test]
fn a_crashed_recording_can_still_be_reviewed() -> Result<()> {
    let root = tempfile::tempdir()?;
    let row = |ts: f64, dir: &str, event: Value| {
        json!({"ts": ts, "dir": dir, "event": event}).to_string()
    };
    let command = |id: &str, kind: &str| {
        json!({"type": "computer.commands", "updates": [
            {"op": "ready", "command_id": id, "command": {"type": kind}}]})
    };
    let mut text = [
        row(100.0, "in", json!({"type": "session.created"})),
        row(
            101.0,
            "speech",
            json!({"state": "started", "audio_ms": 900}),
        ),
        row(103.0, "speech", json!({"state": "ended", "audio_ms": 2900})),
        row(
            103.1,
            "audio_stopped",
            json!({"error": "Audio recording stopped"}),
        ),
        row(103.2, "in", command("w", "computer.wait")),
        row(
            103.2,
            "command_begin",
            json!({"command_id": "w", "waited_ms": 0.1}),
        ),
        row(
            103.4,
            "command_end",
            json!({"command_id": "w", "ms": 200.0, "status": "succeeded"}),
        ),
        row(103.7, "in", command("a", "computer.click")),
        row(
            103.7,
            "command_begin",
            json!({"command_id": "a", "waited_ms": 0.1}),
        ),
    ]
    .join("\n");
    text.push_str("\n{\"ts\":104.0,\"dir\":\"fra");
    fs::write(root.path().join("events.jsonl"), text)?;
    let report = review::report(root.path())?;
    for expected in [
        "Settings are missing",
        "no end recorded (crashed, killed or still running)",
        "End of speech to command  700 ms (once)",
        "Unfinished commands       1",
        "click -> started, never finished",
        "Unreadable lines          1",
        "STOPPED EARLY at 3.10",
        "Frame age when sent       not measured",
    ] {
        assert!(
            report.contains(expected),
            "missing {expected:?} in\n{report}"
        );
    }
    Ok(())
}

#[test]
fn old_recordings_are_deleted_and_nothing_else() -> Result<()> {
    let root = tempfile::tempdir()?;
    let now = UNIX_EPOCH + Duration::from_secs(1_798_613_785);
    assert_eq!(id_for(now), "2026-12-30T06-56-25Z");
    assert_eq!(started_at("2026-12-30T06-56-25Z-2"), Some(1_798_613_785));
    for days in [0, 59, 60, 364, 365, 366, 1500, 20_000] {
        let time = UNIX_EPOCH + Duration::from_secs(days * 86_400 + 3661);
        assert_eq!(started_at(&id_for(time)), Some(days * 86_400 + 3661));
    }
    let day = Duration::from_secs(86_400);
    for age in [15, 13] {
        let dir = create_folder(root.path(), now - age * day)?;
        create_file(&dir.join("settings.json"))?;
        create_file(&dir.join("events.jsonl"))?;
    }
    // Someone else's folder with a name like ours.
    fs::create_dir(root.path().join("2025-01-01T00-00-00Z"))?;
    fs::create_dir(root.path().join("notes"))?;
    let again = create_folder(root.path(), now - 13 * day)?;
    assert!(again.ends_with("2026-12-17T06-56-25Z-2"));
    prune(root.path(), now);
    let mut left: Vec<_> = fs::read_dir(root.path())?
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(
        left,
        [
            "2025-01-01T00-00-00Z",
            "2026-12-17T06-56-25Z",
            "2026-12-17T06-56-25Z-2",
            "notes"
        ]
    );
    Ok(())
}

#[test]
fn a_typed_retry_ends_the_wait_for_an_answer_to_speech() -> Result<()> {
    let root = tempfile::tempdir()?;
    let row = |ts: f64, dir: &str, event: Value| {
        json!({"ts": ts, "dir": dir, "event": event}).to_string()
    };
    let text = [
        row(100.0, "speech", json!({"state": "started", "audio_ms": 0})),
        row(101.0, "speech", json!({"state": "ended", "audio_ms": 1000})),
        row(
            104.0,
            "out",
            json!({"type": "input.text.append", "text": "Click it"}),
        ),
        row(
            104.5,
            "in",
            json!({"type": "computer.commands", "updates": [
            {"op": "ready", "command_id": "a", "command": {"type": "computer.click"}}]}),
        ),
    ];
    fs::write(root.path().join("events.jsonl"), text.join("\n"))?;
    let report = review::report(root.path())?;
    for expected in [
        "End of speech to command  not measured (no command followed)",
        "Typed request to command  500 ms (once)",
    ] {
        assert!(
            report.contains(expected),
            "missing {expected:?} in\n{report}"
        );
    }
    Ok(())
}
