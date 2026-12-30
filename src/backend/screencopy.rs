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
    globals::{GlobalListContents, registry_queue_init},
    protocol::{
        wl_buffer::WlBuffer,
        wl_output::{self, WlOutput},
        wl_registry,
        wl_shm::{Format, WlShm},
        wl_shm_pool::WlShmPool,
    },
};
use wayland_protocols_wlr::screencopy::v1::client::{
    zwlr_screencopy_frame_v1::{self, Flags, ZwlrScreencopyFrameV1},
    zwlr_screencopy_manager_v1::ZwlrScreencopyManagerV1,
};

use crate::protocol::Screen;

const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Default)]
pub(super) struct Screencopy(Arc<Mutex<Slot>>);

#[derive(Default)]
enum Slot {
    #[default]
    Closed,
    Open(Box<Session>),
    /// The compositor can't do this, so `grim` takes every frame.
    Unsupported,
}

impl Screencopy {
    /// Blocks until the compositor has copied the output. `None` asks the caller to use `grim`.
    pub fn frame(&self, output: &str, screen: Screen) -> Result<Option<RgbImage>> {
        let mut slot = self.0.lock().unwrap();
        if matches!(*slot, Slot::Closed) {
            *slot = match Session::open(output) {
                Ok(session) => Slot::Open(Box::new(session)),
                Err(e) => {
                    eprintln!("[CAPTURE] Using grim: {e:#}");
                    Slot::Unsupported
                }
            };
        }
        let Slot::Open(session) = &mut *slot else {
            return Ok(None);
        };
        let frame = session.frame(screen);
        if frame.is_err() {
            *slot = Slot::Closed;
        }
        frame.map(Some)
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
    fn check(self) -> Result<()> {
        ensure!(
            matches!(
                self.format,
                Format::Xrgb8888 | Format::Argb8888 | Format::Xbgr8888 | Format::Abgr8888
            ),
            "the compositor sends {:?} pixels",
            self.format
        );
        ensure!(
            self.width > 0
                && self.height > 0
                && u64::from(self.width) * u64::from(self.height) <= 64 * 1024 * 1024
                && self.stride == self.width * 4,
            "unexpected buffer layout {self:?}"
        );
        Ok(())
    }

    fn len(self) -> usize {
        self.stride as usize * self.height as usize
    }
}

#[derive(Default)]
struct State {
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
    conn: Connection,
}

impl Session {
    fn open(name: &str) -> Result<Self> {
        let conn = Connection::connect_to_env()?;
        let (globals, mut queue) = registry_queue_init::<State>(&conn)?;
        let q = queue.handle();
        let shm = globals.bind(&q, 1..=1, ())?;
        // Version 3 announces when it has listed every buffer type.
        let manager = globals
            .bind(&q, 3..=3, ())
            .context("no wlr-screencopy version 3")?;
        for global in globals.contents().clone_list() {
            if global.interface == "wl_output" && global.version >= 4 {
                globals
                    .registry()
                    .bind::<WlOutput, _, _>(global.name, 4, &q, ());
            }
        }
        let mut state = State::default();
        queue.roundtrip(&mut state)?;
        let output = state
            .outputs
            .iter()
            .find(|(_, n)| n == name)
            .with_context(|| format!("no output named {name}"))?
            .0
            .clone();
        let mut session = Self {
            buffer: None,
            resizer: Resizer::new(),
            output,
            manager,
            shm,
            state,
            queue,
            conn,
        };
        // Unsupported pixels must show up here, where the caller can still choose grim.
        session.request()?.destroy();
        Ok(session)
    }

    fn request(&mut self) -> Result<ZwlrScreencopyFrameV1> {
        self.state.layout = None;
        self.state.layouts_done = false;
        self.state.inverted = false;
        self.state.copied = None;
        let q = self.queue.handle();
        let frame = self.manager.capture_output(1, &self.output, &q, ());
        self.wait(|state| state.layouts_done || state.copied.is_some())?;
        let layout = self
            .state
            .layout
            .context("the compositor offered no shared memory buffer")?;
        layout.check()?;
        if self.buffer.as_ref().is_none_or(|b| b.layout != layout) {
            self.buffer = Some(self.allocate(layout)?);
        }
        Ok(frame)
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

    fn frame(&mut self, screen: Screen) -> Result<RgbImage> {
        let frame = self.request()?;
        frame.copy(&self.buffer.as_ref().context("No capture buffer")?.wl);
        self.wait(|state| state.copied.is_some())?;
        frame.destroy();
        ensure!(
            self.state.copied == Some(true),
            "The compositor could not copy the output"
        );
        let Buffer { layout, pixels, .. } = self.buffer.as_ref().context("No capture buffer")?;
        scale(
            &mut self.resizer,
            *layout,
            pixels,
            self.state.inverted,
            screen,
        )
    }

    /// Like `blocking_dispatch`, but an output that never draws can't hang the capture.
    fn wait(&mut self, done: impl Fn(&State) -> bool) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            self.queue.dispatch_pending(&mut self.state)?;
            if done(&self.state) {
                return Ok(());
            }
            self.conn.flush()?;
            let Some(guard) = self.queue.prepare_read() else {
                continue;
            };
            let left = deadline.saturating_duration_since(Instant::now());
            let fd = guard.connection_fd();
            let mut fds = [PollFd::new(&fd, PollFlags::IN | PollFlags::ERR)];
            match poll(&mut fds, Some(&Timespec::try_from(left)?)) {
                Ok(0) => bail!("The compositor sent no frame for {} s", TIMEOUT.as_secs()),
                Ok(_) => {
                    guard.read()?;
                }
                Err(rustix::io::Errno::INTR) => {}
                Err(e) => return Err(e.into()),
            }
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
        if let wl_output::Event::Name { name } = event {
            state.outputs.push((output.clone(), name));
        }
    }
}

impl Dispatch<wl_registry::WlRegistry, GlobalListContents> for State {
    fn event(
        _: &mut Self,
        _: &wl_registry::WlRegistry,
        _: wl_registry::Event,
        _: &GlobalListContents,
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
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
        layout.check()?;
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
        assert!(layout.check().is_err());
        assert!(
            Layout {
                format: Format::Xrgb8888,
                stride: 32,
                ..layout
            }
            .check()
            .is_err()
        );
    }
}
