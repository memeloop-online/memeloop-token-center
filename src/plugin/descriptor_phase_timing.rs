//! Temporary diagnostic for the synchronous admin inventory worker.
use std::{
    cell::Cell,
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Path,
    Read,
    Cpu,
    Abi,
    Compile,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    wall: Duration,
    ops: u64,
    bytes: u64,
}

thread_local! {
    static SAMPLES: Cell<Option<[Sample; 5]>> = const { Cell::new(None) };
}

pub(super) fn inventory<T>(ordinal: usize, f: impl FnOnce() -> T) -> T {
    if !tracing::enabled!(tracing::Level::DEBUG) {
        return f();
    }
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            SAMPLES.set(None);
        }
    }
    SAMPLES.set(Some([Sample::default(); 5]));
    let _reset = Reset;
    let start = Instant::now();
    let result = f();
    let total = start.elapsed();
    let samples = SAMPLES.take().unwrap();
    let [path, read, cpu, abi, compile] = samples;
    let accounted: Duration = samples.iter().map(|sample| sample.wall).sum();
    let ms = |duration: Duration| duration.as_secs_f64() * 1000.0;
    tracing::debug!(
        inventory_ordinal = ordinal,
        total_ms = ms(total),
        path_ms = ms(path.wall),
        path_ops = path.ops,
        read_ms = ms(read.wall),
        read_ops = read.ops,
        read_bytes = read.bytes,
        cpu_ms = ms(cpu.wall),
        cpu_ops = cpu.ops,
        cpu_input_bytes = cpu.bytes,
        abi_grants_ms = ms(abi.wall),
        abi_grants_ops = abi.ops,
        compile_ms = ms(compile.wall),
        compile_ops = compile.ops,
        compile_input_bytes = compile.bytes,
        remainder_ms = ms(total.saturating_sub(accounted)),
        "plugin descriptor diagnostic inventory phases"
    );
    result
}

impl Phase {
    pub(super) fn measure<T>(self, f: impl FnOnce() -> T) -> T {
        measure(self, f, |_| 0)
    }

    pub(super) fn input<T>(self, bytes: usize, f: impl FnOnce() -> T) -> T {
        measure(self, f, |_| bytes)
    }
}

pub(super) fn read<E>(f: impl FnOnce() -> Result<Vec<u8>, E>) -> Result<Vec<u8>, E> {
    measure(Phase::Read, f, |result| result.as_ref().map_or(0, Vec::len))
}

fn measure<T>(phase: Phase, f: impl FnOnce() -> T, bytes: impl FnOnce(&T) -> usize) -> T {
    if SAMPLES.get().is_none() {
        return f();
    }
    // Suspend measurement inside the block so accidental nesting cannot count twice.
    let mut samples = SAMPLES.take().unwrap();
    let start = Instant::now();
    let result = f();
    let sample = &mut samples[phase as usize];
    sample.wall += start.elapsed();
    sample.ops += 1;
    sample.bytes += bytes(&result) as u64;
    SAMPLES.set(Some(samples));
    result
}
