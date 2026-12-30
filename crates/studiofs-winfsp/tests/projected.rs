//! Exercise the WinFSP scheduler on hosts without the Windows driver.
#![cfg(not(windows))]

#[path = "../src/context/projected.rs"]
mod projected;
