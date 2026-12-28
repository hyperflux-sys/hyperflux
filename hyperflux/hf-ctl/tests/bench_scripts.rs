//! Checks how the benchmark scripts use `hf-ctl`.
//!
//! The helpers in `bench/lib/common.sh` run the real binary here, against a
//! stand-in for Fluxion that knows VMs only by the names they were given.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

struct FakeFluxion {
    dir: PathBuf,
    vms: Arc<Mutex<BTreeSet<String>>>,
}

impl FakeFluxion {
    fn start(test: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("hf-ctl-{test}-{}", std::process::id()));
        std::fs::create_dir(&dir).expect("create test directory");
        let listener = UnixListener::bind(dir.join("fluxion.sock")).expect("bind socket");
        let vms = Arc::new(Mutex::new(BTreeSet::new()));
        let known = vms.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.expect("accept");
                let mut line = String::new();
                BufReader::new(&stream).read_line(&mut line).expect("read");
                let request = serde_json::from_str(&line).expect("one JSON request");
                writeln!(stream, "{}", answer(&request, &mut known.lock().unwrap()))
                    .expect("respond");
            }
        });
        Self { dir, vms }
    }

    /// Run `script` in bash as a benchmark would, in this test's directory.
    fn bash(&self, script: &str) -> Output {
        Command::new("bash")
            .args(["-euo", "pipefail", "-c"])
            .arg(format!(
                "source \"$REPO_ROOT/bench/lib/common.sh\"\n{script}"
            ))
            .current_dir(&self.dir)
            .env("REPO_ROOT", repo_root())
            .env("FLUXION_SOCKET", self.dir.join("fluxion.sock"))
            .env("HF_CTL", env!("CARGO_BIN_EXE_hf-ctl"))
            .output()
            .expect("run bash")
    }

    fn vms(&self) -> Vec<String> {
        self.vms.lock().unwrap().iter().cloned().collect()
    }
}

impl Drop for FakeFluxion {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn answer(request: &Value, vms: &mut BTreeSet<String>) -> Value {
    if request["cmd"] == "create" {
        let name = request["name"].as_str().expect("a named VM").to_string();
        vms.insert(name.clone());
        return json!({"success": true, "message": format!("VM '{name}' created"), "data": {
            "vm_id": 7, "name": name, "uuid": "00000000-0000-4000-8000-000000000007",
            "warnings": ["a warning"],
        }});
    }
    // `run` boots the VM it created by ID.
    let name = match (&request["vm"]["id"], &request["vm"]["name"]) {
        (Value::Number(id), _) if id.as_u64() == Some(7) => vms.first().cloned(),
        (_, Value::String(name)) => vms.get(name).cloned(),
        _ => None,
    };
    let Some(name) = name else {
        return json!({"success": false, "message": format!("VM {} not found", request["vm"])});
    };
    if request["cmd"] == "destroy" {
        vms.remove(&name);
    }
    json!({"success": true, "message": "done", "data": {"cmd": request["cmd"], "name": name}})
}

fn repo_root() -> &'static Path {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn a_benchmark_vm_is_measured_and_destroyed_by_name() {
    let fluxion = FakeFluxion::start("by-name");
    let output = fluxion.bash(
        r#"
        touch app.elf
        bench_run_vm run.log --name web --max-cores 1 --memory 32 --elf app.elf
        bench_save_hf_ctl metrics.json metrics --name web
        bench_hf_ctl bench-metrics --name web
        "#,
    );
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(stderr(&output), "", "nothing went wrong");
    assert_eq!(fluxion.vms(), ["web"]);

    // Messages and warnings must not end up in the JSON.
    let saved = std::fs::read(fluxion.dir.join("metrics.json")).unwrap();
    for (json, cmd) in [(saved, "metrics"), (output.stdout, "bench_metrics")] {
        let json: Value = serde_json::from_slice(&json).expect("nothing but JSON");
        assert_eq!(json, json!({"cmd": cmd, "name": "web"}));
    }

    let output = fluxion.bash("bench_hf_ctl destroy --name web >/dev/null");
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fluxion.vms().is_empty());
}

#[test]
fn a_failed_command_is_reported() {
    let fluxion = FakeFluxion::start("failure");

    let output = fluxion.bash("bench_hf_ctl destroy --name gone; echo reached");
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "the script went on");
    assert!(stderr(&output).contains("not found"), "{}", stderr(&output));

    // Missing metrics do not spoil a result, but they must not go unnoticed.
    let output = fluxion.bash("bench_save_hf_ctl metrics.json metrics --name gone; echo reached");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"reached\n");
    assert!(stderr(&output).contains("not found"), "{}", stderr(&output));
    assert!(
        stderr(&output).contains("metrics.json"),
        "{}",
        stderr(&output)
    );

    let output = fluxion.bash(
        "bench_run_vm run.log --name web --max-cores 1 --memory 32 --elf missing.elf; echo reached",
    );
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "the script went on");
    assert!(
        stderr(&output).contains("missing.elf"),
        "{}",
        stderr(&output)
    );
}

/// `--vm` is a hidden alias of `--name`. Scripts used to give it a VM ID, which
/// is never a name, and hid the error.
///
/// This does not look in `docs`, where a dated record may quote an old command.
#[test]
fn scripts_do_not_use_the_vm_alias() {
    let mut files = Vec::new();
    for dir in ["bench", "eval", "scripts"] {
        collect_files(&repo_root().join(dir), &mut files);
    }
    assert!(!files.is_empty());
    let uses: Vec<String> = files
        .iter()
        .flat_map(|path| {
            let text = std::fs::read_to_string(path).unwrap_or_default();
            text.lines()
                .enumerate()
                .filter(|(_, line)| line.split_whitespace().any(|word| word == "--vm"))
                .map(|(number, _)| format!("{}:{}", path.display(), number + 1))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        uses.is_empty(),
        "use --name or --id instead of --vm:\n{}",
        uses.join("\n")
    );
}

fn collect_files(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read directory") {
        let entry = entry.expect("read directory entry");
        let path = entry.path();
        let file_type = entry.file_type().expect("file type");
        if file_type.is_dir() {
            if entry.file_name() != "target" && entry.file_name() != "deps" {
                collect_files(&path, files);
            }
        } else if file_type.is_file()
            && path
                .extension()
                .is_some_and(|ext| ["md", "py", "sh"].iter().any(|known| ext == *known))
        {
            files.push(path);
        }
    }
}
