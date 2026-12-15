//! The native twin of the wasm module, for parity tests: one request per stdin line, one
//! response per stdout line, through the same `handle` the module exports.
use std::io::{BufRead, Write};

fn main() -> std::io::Result<()> {
    let mut engine = rusthinq_wasm::Engine::default();
    let mut out = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        writeln!(out, "{}", rusthinq_wasm::handle(&mut engine, &line?))?;
        out.flush()?;
    }
    Ok(())
}
