mod files;
mod lifecycle;

use serde_json::Value;
use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

pub(super) fn records(path: &Path) -> Vec<Value> {
    let mut reader = BufReader::new(File::open(path).expect("open log"));
    let mut records = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line).expect("read log") == 0 {
            break;
        }
        assert!(line.ends_with(b"\n"), "no partial record");
        assert!(
            line.len() <= crate::MAX_RECORD_BYTES,
            "escaped record budget"
        );
        records.push(serde_json::from_slice(&line).expect("valid JSON record"));
    }
    records
}
