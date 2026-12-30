//! Copies an output through wlr-screencopy on a connection that stays open.
//! Starting `grim` for each frame takes about 0.3 s on a 5K output, mostly for
//! scaling, so Skydive would get three stale frames a second.
use std::{
    fs::File,
    os::fd::AsFd,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use fast_image_resize::{FilterType, PixelType, ResizeAlg, ResizeOptions, Resizer, images};
use image::RgbImage;
use memmap2::{Mmap, MmapOptions};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{MemfdFlags, ftruncate, memfd_create},
};
use wayland_client::{
    Connection, Dispatch, EventQueue, QueueHandle, WEnum, delegate_noop,
    protocol::{
        wl_buffer::WlBuffer,
        wl_callback::{self, WlCallback},
        wl_output::{self, Transform, WlOutput},
        wl_registry::{self, WlRegistry},
        wl_shm::{Format, WlShm},
        wl_shm_pool::WlShmPool,
    },
};
use wayland_protocols_wlr::screencopy::v1::client::{
    zwlr_screencopy_frame_v1::{self, Flags, ZwlrScreencopyFrameV1},
    zwlr_screencopy_manager_v1::ZwlrScreencopyManagerV1,
};

use crate::protocol::Screen;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(1);
const FRAME_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Default)]
pub(super) struct Screencopy(Arc<Mutex<Slot>>);

#[derive(Default)]
enum Slot {
    #[default]
    Closed,
    Open(Box<Session>),
    /// The compositor has no wlr-screencopy, so `grim` takes every frame.
    Unsupported,
}

impl Screencopy {
    /// Blocks until the compositor has copied the output. `None` asks the caller to use `grim`,
    /// which also handles rotated outputs and other pixel formats.
    pub fn frame(&self, output: &str, screen: Screen) -> Result<Option<RgbImage>> {
        let mut slot = self.0.lock().unwrap();
        if matches!(*slot, Slot::Closed) {
            *slot = match Session::open(output)? {
                Some(session) => Slot::Open(Box::new(session)),
                None => Slot::Unsupported,
            };
        }
        let Slot::Open(session) = &mut *slot else {
            return Ok(None);
        };
        let frame = session.frame(screen);
        if frame.is_err() {
            *slot = Slot::Closed;
        }
        frame
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Layout {
    format: Format,
    width: u32,
    height: u32,
    stride: u32,
}

impl Layout {
    fn supported(self) -> bool {
        matches!(
            self.format,
            Format::Xrgb8888 | Format::Argb8888 | Format::Xbgr8888 | Format::Abgr8888
        ) && self.stride == self.width * 4
    }

    fn len(self) -> usize {
        self.stride as usize * self.height as usize
    }
}

#[derive(Default)]
struct State {
    synced: bool,
    globals: Vec<(u32, String, u32)>,
    rotated: Vec<WlOutput>,
    outputs: Vec<(WlOutput, String)>,
    layout: Option<Layout>,
    layouts_done: bool,
    inverted: bool,
    copied: Option<bool>,
}

struct Buffer {
    layout: Layout,
    wl: WlBuffer,
    pixels: Mmap,
}

impl Drop for Buffer {
    fn drop(&mut self) {
        self.wl.destroy();
    }
}

struct Session {
    buffer: Option<Buffer>,
    resizer: Resizer,
    output: WlOutput,
    manager: ZwlrScreencopyManagerV1,
    shm: WlShm,
    state: State,
    queue: EventQueue<State>,
}

impl Session {
    /// `None` when no compositor with wlr-screencopy answers.
    fn open(name: &str) -> Result<Option<Self>> {
        let Ok(conn) = Connection::connect_to_env() else {
            return Ok(None);
        };
        let mut queue = conn.new_event_queue::<State>();
        let mut state = State::default();
        let q = queue.handle();
        let registry = conn.display().get_registry(&q, ());
        conn.display().sync(&q, ());
        if wait(&mut queue, &mut state, HANDSHAKE_TIMEOUT, |s| s.synced).is_err() {
            return Ok(None);
        }
        let global = |state: &State, interface: &str, version: u32| {
            let found = |(_, i, v): &&(u32, String, u32)| i == interface && *v >= version;
            state.globals.iter().find(found).map(|(id, ..)| *id)
        };
        // Version 3 announces when it has listed every buffer type.
        let (Some(manager), Some(shm)) = (
            global(&state, "zwlr_screencopy_manager_v1", 3),
            global(&state, "wl_shm", 1),
        ) else {
            return Ok(None);
        };
        let manager = registry.bind(manager, 3, &q, ());
        let shm = registry.bind(shm, 1, &q, ());
        for (id, interface, version) in &state.globals {
            if interface == "wl_output" && *version >= 4 {
                registry.bind::<WlOutput, _, _>(*id, 4, &q, ());
            }
        }
        state.synced = false;
        conn.display().sync(&q, ());
        // Outputs before version 4 have no name.
        if wait(&mut queue, &mut state, HANDSHAKE_TIMEOUT, |s| s.synced).is_err()
            || state.outputs.is_empty()
        {
            return Ok(None);
        }
        let output = state
            .outputs
            .iter()
            .find(|(_, n)| n == name)
            .with_context(|| format!("No output named {name}"))?
            .0
            .clone();
        Ok(Some(Self {
            buffer: None,
            resizer: Resizer::new(),
            output,
            manager,
            shm,
            state,
            queue,
        }))
    }

    fn allocate(&self, layout: Layout) -> Result<Buffer> {
        let file = File::from(memfd_create("freefall-capture", MemfdFlags::CLOEXEC)?);
        ftruncate(&file, layout.len() as u64)?;
        // SAFETY: only the compositor writes to this private file, and pixels are
        // read after it reports the copy as finished. The file never shrinks.
        let pixels = unsafe { MmapOptions::new().len(layout.len()).map(&file)? };
        let q = self.queue.handle();
        let pool = self
            .shm
            .create_pool(file.as_fd(), i32::try_from(layout.len())?, &q, ());
        let wl = pool.create_buffer(
            0,
            layout.width as i32,
            layout.height as i32,
            layout.stride as i32,
            layout.format,
            &q,
            (),
        );
        pool.destroy();
        Ok(Buffer { layout, wl, pixels })
    }

    fn frame(&mut self, screen: Screen) -> Result<Option<RgbImage>> {
        self.state.layout = None;
        self.state.layouts_done = false;
        self.state.inverted = false;
        self.state.copied = None;
        let q = self.queue.handle();
        let frame = self.manager.capture_output(1, &self.output, &q, ());
        self.wait(|state| state.layouts_done || state.copied.is_some())?;
        ensure!(
            self.state.copied.is_none(),
            "The compositor could not copy the output"
        );
        let Some(layout) = self
            .state
            .layout
            .filter(|layout| layout.supported() && !self.state.rotated.contains(&self.output))
        else {
            frame.destroy();
            return Ok(None);
        };
        let buffer = match self.buffer.take() {
            Some(buffer) if buffer.layout == layout => buffer,
            _ => self.allocate(layout)?,
        };
        frame.copy(&buffer.wl);
        self.wait(|state| state.copied.is_some())?;
        frame.destroy();
        ensure!(
            self.state.copied == Some(true),
            "The compositor could not copy the output"
        );
        let image = scale(
            &mut self.resizer,
            layout,
            &buffer.pixels,
            self.state.inverted,
            screen,
        )?;
        self.buffer = Some(buffer);
        Ok(Some(image))
    }

    fn wait(&mut self, done: impl Fn(&State) -> bool) -> Result<()> {
        wait(&mut self.queue, &mut self.state, FRAME_TIMEOUT, done)
    }
}

/// Like `blocking_dispatch`, but a silent compositor can't hang the capture.
fn wait(
    queue: &mut EventQueue<State>,
    state: &mut State,
    timeout: Duration,
    done: impl Fn(&State) -> bool,
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        queue.dispatch_pending(state)?;
        if done(state) {
            return Ok(());
        }
        queue.flush()?;
        let Some(guard) = queue.prepare_read() else {
            continue;
        };
        let left = deadline.saturating_duration_since(Instant::now());
        let fd = guard.connection_fd();
        let mut fds = [PollFd::new(&fd, PollFlags::IN | PollFlags::ERR)];
        match poll(&mut fds, Some(&Timespec::try_from(left)?)) {
            Ok(0) => bail!("The compositor did not answer for {} s", timeout.as_secs()),
            Ok(_) => {
                guard.read()?;
            }
            Err(rustix::io::Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
    }
}

fn scale(
    resizer: &mut Resizer,
    layout: Layout,
    pixels: &[u8],
    inverted: bool,
    screen: Screen,
) -> Result<RgbImage> {
    let source = images::ImageRef::new(layout.width, layout.height, pixels, PixelType::U8x4)?;
    let mut scaled = images::Image::new(screen.width, screen.height, PixelType::U8x4);
    let options = ResizeOptions::new()
        .resize_alg(ResizeAlg::Convolution(FilterType::Bilinear))
        .use_alpha(false);
    resizer.resize(&source, &mut scaled, &options)?;
    let blue_first = matches!(layout.format, Format::Xrgb8888 | Format::Argb8888);
    let mut rgb = Vec::with_capacity(screen.width as usize * screen.height as usize * 3);
    for &[a, g, c, _] in scaled.buffer().as_chunks::<4>().0 {
        rgb.extend_from_slice(&if blue_first { [c, g, a] } else { [a, g, c] });
    }
    let mut image =
        RgbImage::from_raw(screen.width, screen.height, rgb).context("Invalid frame size")?;
    if inverted {
        image::imageops::flip_vertical_in_place(&mut image);
    }
    Ok(image)
}

impl Dispatch<ZwlrScreencopyFrameV1, ()> for State {
    fn event(
        state: &mut Self,
        _: &ZwlrScreencopyFrameV1,
        event: zwlr_screencopy_frame_v1::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        use zwlr_screencopy_frame_v1::Event;
        match event {
            Event::Buffer {
                format: WEnum::Value(format),
                width,
                height,
                stride,
            } => {
                state.layout = Some(Layout {
                    format,
                    width,
                    height,
                    stride,
                });
            }
            Event::BufferDone => state.layouts_done = true,
            Event::Flags {
                flags: WEnum::Value(flags),
            } => state.inverted = flags.contains(Flags::YInvert),
            Event::Ready { .. } => state.copied = Some(true),
            Event::Failed => state.copied = Some(false),
            _ => {}
        }
    }
}

impl Dispatch<WlOutput, ()> for State {
    fn event(
        state: &mut Self,
        output: &WlOutput,
        event: wl_output::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            wl_output::Event::Name { name } => state.outputs.push((output.clone(), name)),
            wl_output::Event::Geometry { transform, .. } => {
                state.rotated.retain(|o| o != output);
                if transform != WEnum::Value(Transform::Normal) {
                    state.rotated.push(output.clone());
                }
            }
            _ => {}
        }
    }
}

impl Dispatch<WlRegistry, ()> for State {
    fn event(
        state: &mut Self,
        _: &WlRegistry,
        event: wl_registry::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if let wl_registry::Event::Global {
            name,
            interface,
            version,
        } = event
        {
            state.globals.push((name, interface, version));
        }
    }
}

impl Dispatch<WlCallback, ()> for State {
    fn event(
        state: &mut Self,
        _: &WlCallback,
        event: wl_callback::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        state.synced |= matches!(event, wl_callback::Event::Done { .. });
    }
}

delegate_noop!(State: ignore WlShm);
delegate_noop!(State: ignore WlShmPool);
delegate_noop!(State: ignore WlBuffer);
delegate_noop!(State: ignore ZwlrScreencopyManagerV1);

#[cfg(test)]
mod tests {
    use super::*;

    fn scaled(format: Format, inverted: bool) -> Result<RgbImage> {
        // A 4x4 output: red above blue, in the byte order of the format.
        let (red, blue) = if format == Format::Xrgb8888 {
            ([0, 0, 255, 0], [255, 0, 0, 0])
        } else {
            ([255, 0, 0, 0], [0, 0, 255, 0])
        };
        let pixels = [[red; 8], [blue; 8]].concat().concat();
        let layout = Layout {
            format,
            width: 4,
            height: 4,
            stride: 16,
        };
        assert!(layout.supported());
        let screen = Screen {
            width: 4,
            height: 4,
            ink: false,
        };
        scale(&mut Resizer::new(), layout, &pixels, inverted, screen)
    }

    #[test]
    fn colours_and_direction_match_the_output() -> Result<()> {
        for format in [Format::Xrgb8888, Format::Xbgr8888] {
            let image = scaled(format, false)?;
            assert_eq!(image.get_pixel(0, 0).0, [255, 0, 0], "{format:?}");
            assert_eq!(image.get_pixel(3, 3).0, [0, 0, 255], "{format:?}");
            assert_eq!(scaled(format, true)?.get_pixel(0, 0).0, [0, 0, 255]);
        }
        Ok(())
    }

    /// `FREEFALL_TEST_OUTPUT=Virtual-1 cargo test screencopy -- --ignored --nocapture`
    #[test]
    #[ignore = "copies a real output of the running compositor"]
    fn copies_a_real_output() -> Result<()> {
        let output = std::env::var("FREEFALL_TEST_OUTPUT")?;
        let screen = Screen {
            width: 1280,
            height: 720,
            ink: false,
        };
        let capture = Screencopy::default();
        let mut times = Vec::new();
        for _ in 0..20 {
            let start = Instant::now();
            let image = capture.frame(&output, screen)?.context("grim was chosen")?;
            times.push(start.elapsed());
            ensure!(
                image.pixels().any(|p| p != image.get_pixel(0, 0)),
                "Blank frame"
            );
        }
        let grim = std::process::Command::new("grim")
            .args(["-c", "-t", "jpeg", "-q", "95", "-o", &output, "-"])
            .output()?;
        let grim = image::load_from_memory(&grim.stdout)?
            .thumbnail_exact(screen.width, screen.height)
            .into_rgb8();
        let ours = capture.frame(&output, screen)?.context("grim was chosen")?;
        let difference: u64 = std::iter::zip(ours.as_raw(), grim.as_raw())
            .map(|(a, b)| u64::from(a.abs_diff(*b)))
            .sum();
        let mean = difference as f64 / ours.as_raw().len() as f64;
        println!("mean difference from grim {mean:.2} of 255");
        ensure!(mean < 5.0, "The picture differs from grim's");
        println!("first {:?}", times.remove(0));
        times.sort();
        println!("median {:?}, slowest {:?}", times[9], times[18]);
        Ok(())
    }

    #[test]
    fn unknown_pixels_are_refused() {
        let layout = Layout {
            format: Format::Xrgb2101010,
            width: 4,
            height: 4,
            stride: 16,
        };
        assert!(!layout.supported());
        let padded = Layout {
            format: Format::Xrgb8888,
            stride: 32,
            ..layout
        };
        assert!(!padded.supported());
    }
}
