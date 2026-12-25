//! `duckle-runner quack-serve`: a Quack server on this machine's DuckDB, for a
//! Scale-out Scan node to send its shares to.
//!
//! The server is the DuckDB CLI with `quack_serve` called in it, the same binary
//! a run would use, so its release line matches this Duckle's. It lives as long
//! as its stdin is open, and this process holds that stdin: stopping this
//! process, by Ctrl+C or a kill, stops the server with it.
//!
//! On Linux with an NVIDIA GPU the server loads Sirius, the way a run does
//! (`--gpu`, or `DUCKLE_GPU`), so each share a node sends runs on the GPU where
//! Sirius supports the query.

use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use duckle_duckdb_engine::gpu;

const USAGE: &str = "\
usage: duckle-runner quack-serve [--listen <host:port>] [--token-env <VAR>]
                                 [--threads <n>] [--memory-limit <size>] [--init <file.sql>]
                                 [--no-tls | --tls-cert <pem> --tls-key <pem>]
                                 [--gpu auto|on|off] [--duckdb <path>]

Serve this machine's DuckDB over Quack for a Scale-out Scan node.

  --listen       where to listen (default localhost:9494; 0.0.0.0:9494 serves other machines)
  --token-env    the environment variable holding the token clients send (default
                 DUCKLE_QUACK_TOKEN, at least 4 characters). It is read from the
                 environment so it stays out of the process list.
  --init         SQL run before serving, e.g. a CREATE SECRET for the object storage the
                 shares read
  --no-tls       plain HTTP, for a private network (tick Plain HTTP on the node)
  --tls-cert/--tls-key  a certificate and key clients trust
  --gpu          load NVIDIA Sirius on Linux (default: DUCKLE_GPU, else auto)

A server reached from another machine needs --no-tls or --tls-cert/--tls-key: Quack's own
default there is a self-signed certificate, which a client does not trust.";

struct Options {
    listen: String,
    token_env: String,
    threads: Option<u32>,
    memory_limit: Option<String>,
    init: Option<PathBuf>,
    no_tls: bool,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    gpu: Option<String>,
    duckdb: Option<PathBuf>,
}

fn parse(args: &[String]) -> Result<Option<Options>, String> {
    let mut o = Options {
        listen: "localhost:9494".into(),
        token_env: "DUCKLE_QUACK_TOKEN".into(),
        threads: None,
        memory_limit: None,
        init: None,
        no_tls: false,
        cert: None,
        key: None,
        gpu: None,
        duckdb: None,
    };
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut value = |name: &str| it.next().cloned().ok_or_else(|| format!("{name} needs a value"));
        match a.as_str() {
            "-h" | "--help" => return Ok(None),
            "--listen" => o.listen = value("--listen")?,
            "--token-env" => o.token_env = value("--token-env")?,
            "--threads" => {
                let v = value("--threads")?;
                o.threads = Some(v.parse().map_err(|_| format!("--threads must be a number, not '{v}'"))?);
            }
            "--memory-limit" => o.memory_limit = Some(value("--memory-limit")?),
            "--init" => o.init = Some(PathBuf::from(value("--init")?)),
            "--no-tls" => o.no_tls = true,
            "--tls-cert" => o.cert = Some(PathBuf::from(value("--tls-cert")?)),
            "--tls-key" => o.key = Some(PathBuf::from(value("--tls-key")?)),
            "--gpu" => o.gpu = Some(value("--gpu")?),
            "--duckdb" => o.duckdb = Some(PathBuf::from(value("--duckdb")?)),
            other => return Err(format!("unknown option '{other}'\n\n{USAGE}")),
        }
    }
    Ok(Some(o))
}

/// The host and port of `--listen`, IPv6 in brackets.
fn split_listen(listen: &str) -> Result<(String, u16), String> {
    let bad = || format!("--listen takes host:port, not '{listen}'");
    let (host, port) = match listen.strip_prefix('[') {
        Some(rest) => {
            let (h, p) = rest.split_once("]:").ok_or_else(bad)?;
            (format!("[{h}]"), p)
        }
        None => {
            let (h, p) = listen.rsplit_once(':').ok_or_else(bad)?;
            (h.to_string(), p)
        }
    };
    let port = port.parse::<u16>().map_err(|_| bad())?;
    if host.is_empty() {
        return Err(bad());
    }
    Ok((host, port))
}

/// Reachable only from this machine, which Quack serves without TLS.
fn is_local(host: &str) -> bool {
    matches!(host.to_ascii_lowercase().as_str(), "localhost" | "127.0.0.1" | "[::1]")
}

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The `quack_serve` call for these options.
fn serve_sql(o: &Options, token: &str) -> Result<String, String> {
    let (host, _) = split_listen(&o.listen)?;
    let mut args = format!("{}, token := {}", lit(&format!("quack:{}", o.listen)), lit(token));
    if !is_local(&host) {
        args.push_str(", allow_other_hostname := true");
    }
    if o.no_tls {
        args.push_str(", disable_ssl := true");
    }
    if let (Some(c), Some(k)) = (&o.cert, &o.key) {
        let path = |p: &PathBuf| p.to_string_lossy().replace('\\', "/");
        args.push_str(&format!(", ssl_cert_file := {}, ssl_key_file := {}", lit(&path(c)), lit(&path(k))));
    }
    Ok(format!("CALL quack_serve({args});\n"))
}

/// Refusals that need no DuckDB: what a server reached from elsewhere needs.
fn check(o: &Options, token: Option<&str>) -> Result<(), String> {
    match token {
        Some(t) if t.chars().count() >= 4 => {}
        _ => {
            return Err(format!(
                "set {} to the token clients will send (at least 4 characters). It is read from the \
                 environment so it stays out of the process list",
                o.token_env
            ))
        }
    }
    let (host, _) = split_listen(&o.listen)?;
    if o.cert.is_some() != o.key.is_some() {
        return Err("--tls-cert and --tls-key go together".into());
    }
    if o.no_tls && o.cert.is_some() {
        return Err("--no-tls and --tls-cert cannot both be given".into());
    }
    if !is_local(&host) && !o.no_tls && o.cert.is_none() {
        return Err(format!(
            "serving other machines on {} needs --tls-cert and --tls-key with a certificate the clients \
             trust, or --no-tls on a private network (then tick Plain HTTP on the Scale-out Scan node). \
             Quack's own default there is a self-signed certificate, which a client does not trust",
            o.listen
        ));
    }
    Ok(())
}

pub fn run() -> Result<i32, String> {
    let args: Vec<String> = std::env::args().skip(2).collect();
    let Some(o) = parse(&args)? else {
        println!("{USAGE}");
        return Ok(0);
    };
    let token = std::env::var(&o.token_env).ok();
    check(&o, token.as_deref())?;
    let token = token.unwrap_or_default();
    let bin = crate::resolve_duckdb(o.duckdb.clone())?;

    // A statement that fails (a bad --init, say) stops the server, rather than
    // leaving it serving without what was meant to be set up first.
    let mut sql = String::from(".bail on\n");
    if let Some(n) = o.threads {
        sql.push_str(&format!("SET threads = {n};\n"));
    }
    if let Some(m) = &o.memory_limit {
        sql.push_str(&format!("SET memory_limit = {};\n", lit(m)));
    }
    if let Some(path) = &o.init {
        let text = std::fs::read_to_string(path).map_err(|e| format!("--init {}: {e}", path.display()))?;
        sql.push_str(&text);
        sql.push('\n');
    }
    // The GPU decision a run makes, with this server's own mode. Holding the
    // answer holds the machine's GPU lock for as long as the server runs.
    if let Some(m) = &o.gpu {
        gpu::parse_mode(m)?;
        std::env::set_var("DUCKLE_GPU", m);
    }
    let gpu_note;
    let _gpu = match gpu::for_run(&bin)? {
        gpu::RunGpu::Gpu(run, note) => {
            sql.push_str(&gpu::session_sql(&run));
            gpu_note = Some(note);
            Some(run)
        }
        gpu::RunGpu::Cpu(note) => {
            gpu_note = note;
            None
        }
    };
    sql.push_str(&serve_sql(&o, &token)?);

    let mut cmd = Command::new(&bin);
    cmd.args([":memory:", "-no-init"])
        .env("DUCKDB_AGENT_MODE", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(cfg) = gpu::config_for_children() {
        cmd.env("SIRIUS_CONFIG_FILE", cfg);
    }
    let mut child = cmd.spawn().map_err(|e| format!("could not start {}: {e}", bin.display()))?;
    let mut stdin = child.stdin.take().expect("piped");
    stdin
        .write_all(sql.as_bytes())
        .map_err(|e| format!("could not hand the server its SQL: {e}"))?;
    stdin.flush().ok();

    // Ready once a client can ask it something.
    let (host, port) = split_listen(&o.listen)?;
    let reach = if host == "0.0.0.0" || host == "[::]" { "localhost".to_string() } else { host };
    let probe = format!(
        "SELECT v FROM quack_query({}, 'SELECT version() AS v', token := {}{});\n",
        lit(&format!("quack:{reach}:{port}")),
        lit(&token),
        if o.no_tls || is_local(&reach) { ", disable_ssl := true" } else { "" }
    );
    let started = Instant::now();
    let version = loop {
        if let Ok(Some(status)) = child.try_wait() {
            return Err(format!("the server stopped before it answered ({status})"));
        }
        if let Some(v) = ask(&bin, &probe) {
            break v;
        }
        // The first start can download the quack extension.
        if started.elapsed() > Duration::from_secs(180) {
            let _ = child.kill();
            return Err(format!("the server on {} did not answer within 3 minutes", o.listen));
        }
        std::thread::sleep(Duration::from_millis(250));
    };
    println!("Quack server ready on quack:{} (DuckDB {version})", o.listen);
    if let Some(note) = gpu_note {
        println!("{note}");
    }
    println!("Point a Scale-out Scan node at {}. Ctrl+C stops it.", o.listen);
    std::io::stdout().flush().ok();

    let status = child.wait().map_err(|e| format!("waiting for the server: {e}"))?;
    drop(stdin);
    Ok(status.code().unwrap_or(1))
}

/// The one value `sql` returns, or None if the server did not answer.
fn ask(bin: &std::path::Path, sql: &str) -> Option<String> {
    let mut child = Command::new(bin)
        .args([":memory:", "-no-init", "-list", "-noheader"])
        .env("DUCKDB_AGENT_MODE", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    child.stdin.take()?.write_all(sql.as_bytes()).ok()?;
    let mut stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = std::io::Read::read_to_end(&mut std::io::Read::take(&mut stdout, 1024 * 1024), &mut buf);
        buf
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };
    if !status.success() {
        return None;
    }
    let out = reader.join().ok()?;
    out.as_slice().lines().map_while(Result::ok).map(|l| l.trim().to_string()).find(|l| !l.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(args: &[&str]) -> Options {
        parse(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap().unwrap()
    }

    #[test]
    fn a_server_for_other_machines_says_how_it_is_reached() {
        let tok = Some("s3cr3t");
        assert!(check(&opts(&[]), tok).is_ok(), "localhost needs no TLS choice");
        let err = check(&opts(&["--listen", "0.0.0.0:9494"]), tok).unwrap_err();
        assert!(err.contains("--no-tls") && err.contains("--tls-cert"), "{err}");
        assert!(check(&opts(&["--listen", "0.0.0.0:9494", "--no-tls"]), tok).is_ok());
        assert!(check(&opts(&["--listen", "w1:9494", "--tls-cert", "c.pem"]), tok).is_err(), "a cert needs its key");
        let none = check(&opts(&[]), None).unwrap_err();
        assert!(none.contains("DUCKLE_QUACK_TOKEN"), "{none}");
        assert!(check(&opts(&[]), Some("abc")).is_err(), "Quack wants at least 4 characters");
    }

    #[test]
    fn the_serve_call_carries_what_the_options_say() {
        let o = opts(&["--listen", "0.0.0.0:9500", "--no-tls"]);
        assert_eq!(
            serve_sql(&o, "it's").unwrap(),
            "CALL quack_serve('quack:0.0.0.0:9500', token := 'it''s', allow_other_hostname := true, \
             disable_ssl := true);\n"
        );
        let o = opts(&["--listen", "[::1]:9494"]);
        assert_eq!(serve_sql(&o, "tok1").unwrap(), "CALL quack_serve('quack:[::1]:9494', token := 'tok1');\n");
        assert!(split_listen("9494").is_err());
        assert_eq!(split_listen("[fe80::1]:9600").unwrap(), ("[fe80::1]".to_string(), 9600));
    }
}
