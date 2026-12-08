use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Barrier, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};

pub const WARMUP: Duration = Duration::from_secs(1);

pub type Writer<'a, W> = Box<dyn FnOnce(&Window) -> Result<W> + Send + 'a>;

pub struct Window {
    ready: Barrier,
    epoch: OnceLock<Instant>,
    stop: AtomicBool,
    duration: Duration,
}

impl Window {
    fn start(&self) {
        self.ready.wait();
        self.epoch.get_or_init(Instant::now);
    }

    fn measured_start(&self) -> Instant {
        *self.epoch.get().unwrap() + WARMUP
    }

    fn end(&self) -> Instant {
        self.measured_start() + self.duration
    }

    pub fn next(&self) -> Option<Instant> {
        let now = Instant::now();
        (!self.stop.load(Relaxed) && now < self.end()).then_some(now)
    }

    pub fn measured(&self, start: Instant, end: Instant) -> bool {
        start >= self.measured_start() && end < self.end()
    }
}

pub fn run<R: Send, W: Send>(
    threads: usize,
    duration: Duration,
    read: impl Fn(usize, &Window) -> Result<R> + Sync,
    write: Option<Writer<'_, W>>,
) -> Result<(Vec<R>, Option<W>)> {
    let window = Window {
        ready: Barrier::new(threads + usize::from(write.is_some()) + 1),
        epoch: OnceLock::new(),
        stop: AtomicBool::new(false),
        duration,
    };
    thread::scope(|scope| {
        let readers = (0..threads)
            .map(|id| {
                let (window, read) = (&window, &read);
                scope.spawn(move || {
                    window.start();
                    read(id, window)
                })
            })
            .collect::<Vec<_>>();
        let writer = write.map(|write| {
            let window = &window;
            scope.spawn(move || {
                window.start();
                write(window)
            })
        });
        window.start();
        thread::sleep(window.end().saturating_duration_since(Instant::now()));
        window.stop.store(true, Relaxed);
        let readers = readers
            .into_iter()
            .map(|reader| reader.join().ok().context("reader panicked")?)
            .collect::<Result<Vec<_>>>()?;
        let writer = writer
            .map(|writer| writer.join().ok().context("writer panicked")?)
            .transpose()?;
        Ok((readers, writer))
    })
}
