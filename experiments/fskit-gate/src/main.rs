mod model;
mod store;
#[cfg(test)]
mod tests;

use model::*;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    time::Duration,
};

#[derive(Deserialize)]
struct Config {
    run: String,
    control_token: String,
    callback_token: String,
    port: Option<u16>,
}

// One bounded HTTP request per connection, loopback only. The Swift adapter uses
// Foundation HTTP framing; there is no second business implementation in Swift.
fn request(stream: &mut TcpStream) -> Result<(String, Value)> {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        if header.len() >= 16 * 1024 {
            return Err(libc::E2BIG);
        }
        let mut byte = [0];
        io(stream.read_exact(&mut byte))?;
        header.push(byte[0]);
    }
    let header = std::str::from_utf8(&header).map_err(|_| libc::EINVAL)?;
    let mut lines = header.split("\r\n");
    let first: Vec<_> = lines
        .next()
        .ok_or(libc::EINVAL)?
        .split_whitespace()
        .collect();
    if first.len() != 3 || first[0] != "POST" || !["/control", "/callback"].contains(&first[1]) {
        return Err(libc::EINVAL);
    }
    let mut length = None;
    for line in lines.filter(|l| !l.is_empty()) {
        let (k, v) = line.split_once(':').ok_or(libc::EINVAL)?;
        if k.eq_ignore_ascii_case("transfer-encoding") {
            return Err(libc::EINVAL);
        }
        if k.eq_ignore_ascii_case("content-length") {
            if length.is_some() {
                return Err(libc::EINVAL);
            }
            length = Some(v.trim().parse::<usize>().map_err(|_| libc::EINVAL)?);
        }
    }
    let len = length.ok_or(libc::EINVAL)?;
    if len > MAX_FRAME {
        return Err(libc::E2BIG);
    }
    let mut data = vec![0; len];
    io(stream.read_exact(&mut data))?;
    let q = serde_json::from_slice(&data).map_err(|_| libc::EINVAL)?;
    Ok((first[1].to_owned(), q))
}
fn response(stream: &mut TcpStream, result: Result<Value>) -> Result<()> {
    let body = match result {
        Ok(v) => json!({"ok":v}),
        Err(errno) => json!({"errno":errno}),
    };
    let bytes = serde_json::to_vec(&body).map_err(|_| libc::EIO)?;
    if bytes.len() > MAX_FRAME {
        return Err(libc::E2BIG);
    }
    io(write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    ))?;
    io(stream.write_all(&bytes))
}
fn serve(root: PathBuf) -> Result<()> {
    if io(fs::symlink_metadata(&root))?.file_type().is_symlink() {
        return Err(libc::EINVAL);
    }
    // Single ownership of the durable store, not a callback/reentry lock. The
    // publisher never acquires it and no mounted syscall is made in this process.
    let owner = io(fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("backend.lock")))?;
    owner.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => libc::EBUSY,
        fs::TryLockError::Error(e) => e.raw_os_error().unwrap_or(libc::EIO),
    })?;
    let config: Config = serde_json::from_slice(&io(fs::read(root.join("config.json")))?)
        .map_err(|_| libc::EINVAL)?;
    if !hex(&config.run, 32) || !hex(&config.callback_token, 64) || !hex(&config.control_token, 64)
    {
        return Err(libc::EINVAL);
    }
    let mut store = store::Store::open(root.clone(), config.run.clone())?;
    // Retain the URL's port across an abrupt backend restart while mounted.
    let socket = io(socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    ))?;
    io(socket.set_reuse_address(true))?;
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], config.port.unwrap_or(0)));
    io(socket.bind(&address.into()))?;
    io(socket.listen(16))?;
    let listener: TcpListener = socket.into();
    let ready =
        json!({"run":config.run,"pid":std::process::id(),"port":io(listener.local_addr())?.port()});
    io(fs::write(
        root.join("ready.json"),
        serde_json::to_vec(&ready).map_err(|_| libc::EIO)?,
    ))?;
    let mut response_failures = 0_u64;
    for stream in listener.incoming() {
        let mut stream = io(stream)?;
        io(stream.set_read_timeout(Some(Duration::from_secs(5))))?;
        io(stream.set_write_timeout(Some(Duration::from_secs(5))))?;
        let mut stop = false;
        let result = (|| {
            let (channel, q) = request(&mut stream)?;
            let control = channel == "/control";
            let token = if control {
                &config.control_token
            } else {
                &config.callback_token
            };
            if q["token"].as_str() != Some(token.as_str()) {
                return Err(libc::EACCES);
            }
            let op = string(&q, "op")?;
            let is_control =
                ["status", "stage", "prepare", "fail_commit", "shutdown"].contains(&op);
            if op != "hello" && is_control != control {
                return Err(libc::EPERM);
            }
            if op == "shutdown" {
                stop = true;
                return Ok(json!({}));
            }
            store.call(&q)
        })();
        if let Err(errno) = response(&mut stream, result) {
            response_failures = response_failures.saturating_add(1);
            if response_failures <= 16 {
                eprintln!("response failed: errno={errno}");
            }
        }
        if stop {
            break;
        }
    }
    eprintln!("response_failures={response_failures}");
    io(fs::remove_file(root.join("ready.json")))?;
    Ok(())
}
fn main() -> std::result::Result<(), String> {
    let mut args = std::env::args_os().skip(1);
    let path = args
        .next()
        .ok_or("usage: weft-p04-fskit-gate STATE_DIRECTORY")?;
    if args.next().is_some() {
        return Err("unexpected arguments".into());
    }
    serve(PathBuf::from(path)).map_err(|e| format!("FSKit gate backend stopped: errno={e}"))
}
