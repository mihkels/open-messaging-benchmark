/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Process launch contract (`PROTO-LAUNCH-01`..`PROTO-LAUNCH-06`): CLI flags, token file
//! read-and-delete, atomic port file publication, and stdin EOF monitoring.

use std::fmt;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::thread;

use tokio::sync::oneshot;

/// Parsed driver launch arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchArgs {
    pub port_file: PathBuf,
    pub token_file: PathBuf,
    pub tags: Vec<(String, String)>,
}

/// Failure parsing CLI launch flags (`PROTO-LAUNCH-01`, exit code 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchFlagError(pub String);

impl fmt::Display for LaunchFlagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LaunchFlagError {}

fn set_once(slot: &mut Option<PathBuf>, flag: &str, value: String) -> Result<(), LaunchFlagError> {
    if slot.is_some() {
        return Err(LaunchFlagError(format!("{flag} given more than once")));
    }
    if value.is_empty() {
        return Err(LaunchFlagError(format!("{flag} requires a non-empty path")));
    }
    *slot = Some(PathBuf::from(value));
    Ok(())
}

fn parse_tag(raw: &str) -> Result<(String, String), LaunchFlagError> {
    let Some(eq) = raw.find('=') else {
        return Err(LaunchFlagError(format!("--tag must be key=value: {raw}")));
    };
    if eq == 0 {
        return Err(LaunchFlagError(format!("--tag key must not be empty: {raw}")));
    }
    Ok((raw[..eq].to_owned(), raw[eq + 1..].to_owned()))
}

/// Parses `--port-file`, `--token-file`, and repeated `--tag key=value` (`PROTO-LAUNCH-01`, `PROTO-LAUNCH-02`).
pub fn parse_args<I>(args: I) -> Result<LaunchArgs, LaunchFlagError>
where
    I: IntoIterator<Item = String>,
{
    let mut port_file = None;
    let mut token_file = None;
    let mut tags = Vec::new();
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        if arg == "--port-file" {
            let val = iter.next().ok_or_else(|| LaunchFlagError("--port-file requires a value".into()))?;
            set_once(&mut port_file, "--port-file", val)?;
        } else if let Some(val) = arg.strip_prefix("--port-file=") {
            set_once(&mut port_file, "--port-file", val.to_owned())?;
        } else if arg == "--token-file" {
            let val = iter.next().ok_or_else(|| LaunchFlagError("--token-file requires a value".into()))?;
            set_once(&mut token_file, "--token-file", val)?;
        } else if let Some(val) = arg.strip_prefix("--token-file=") {
            set_once(&mut token_file, "--token-file", val.to_owned())?;
        } else if arg == "--tag" {
            let val = iter.next().ok_or_else(|| LaunchFlagError("--tag requires key=value".into()))?;
            tags.push(parse_tag(&val)?);
        } else if let Some(val) = arg.strip_prefix("--tag=") {
            tags.push(parse_tag(val)?);
        }
    }
    let port_file = port_file.ok_or_else(|| LaunchFlagError("--port-file and --token-file are required".into()))?;
    let token_file = token_file.ok_or_else(|| LaunchFlagError("--port-file and --token-file are required".into()))?;
    Ok(LaunchArgs { port_file, token_file, tags })
}

/// Reads the UTF-8 bearer token from `token_file`, trims whitespace, deletes the file
/// immediately after reading, and rejects blank tokens (`PROTO-LAUNCH-03`).
pub fn read_and_delete_token(token_file: &Path) -> Result<String, String> {
    let raw = std::fs::read_to_string(token_file)
        .map_err(|e| format!("Cannot read token file {}: {e}", token_file.display()))?;
    // Delete a readable token file immediately even if its contents turn out to be blank.
    if let Err(e) = std::fs::remove_file(token_file) {
        return Err(format!("Cannot delete token file {}: {e}", token_file.display()));
    }
    let token = raw.trim().to_owned();
    if token.is_empty() {
        return Err(format!("Token file {} is empty", token_file.display()));
    }
    Ok(token)
}

/// Writes the bound TCP port as decimal ASCII to a sibling temp file and atomically renames it
/// onto `port_file` (`PROTO-LAUNCH-05`).
pub fn write_port_atomic(port_file: &Path, port: u16) -> Result<(), String> {
    if port == 0 {
        return Err("Bound port must be non-zero".into());
    }
    let file_name = port_file
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("Invalid port file path {}", port_file.display()))?;
    let tmp = port_file.with_file_name(format!("{file_name}.tmp"));
    std::fs::write(&tmp, port.to_string().as_bytes())
        .map_err(|e| format!("Cannot write temporary port file {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, port_file).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("Cannot rename {} to {}: {e}", tmp.display(), port_file.display())
    })
}

/// Spawns a monitor thread reading `reader` until EOF and sending on `on_eof` (`PROTO-LAUNCH-06`).
pub fn monitor_eof<R: Read + Send + 'static>(mut reader: R, on_eof: oneshot::Sender<()>) {
    let _ = thread::Builder::new().name("driver-supervisor-monitor".into()).spawn(move || {
        let mut buf = [0u8; 64];
        loop {
            match reader.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        let _ = on_eof.send(());
    });
}
