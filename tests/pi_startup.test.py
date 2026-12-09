"""Opt-in smoke test against the installed Pi CLI; no model calls or user state."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


REPO = Path(__file__).resolve().parents[1]

with tempfile.TemporaryDirectory(prefix="pi-notify-startup-") as tmp:
    root = Path(tmp).resolve()
    cwd = root / "project"
    cwd.mkdir()
    sessions = root / "missing" / "sessions"
    state = root / "state"
    env = {
        **os.environ,
        "PI_AGENT_NOTIFY_DIR": str(root / "inbox"),
        "PI_AGENT_NOTIFY_STATE_DIR": str(state),
        "PI_AGENT_NOTIFY_LOG": str(state / "events.log"),
        "PI_AGENT_NOTIFY_SENDER": str(REPO / "scripts/notify_agent.py"),
        "PI_AGENT_NOTIFY_CONTROLLER": str(REPO / "scripts/session_controller.py"),
    }
    env.pop("PI_SUBAGENT_TASK_ID", None)
    assert not sessions.exists()
    result = subprocess.run(
        [os.environ.get("PI_BIN", "pi"), "--offline", "--agent-dir", str(root / "agent"),
         "--no-extensions", "--no-mcp", "--no-skills", "--no-context-files",
         "--no-prompt-templates", "--mode", "rpc", "--session-dir", str(sessions),
         "-e", str(REPO / "extensions/index.ts")],
        cwd=cwd, env=env, input='{"id":"health","type":"get_state"}\n',
        text=True, capture_output=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr
    records = [json.loads(line) for line in result.stdout.split("\n") if line.strip()]
    errors = [r for r in records if r.get("type") == "extension_error"]
    assert not errors, errors
    response = next(r for r in records if r.get("id") == "health")
    assert response["success"], response
    data = response["data"]
    session_file = Path(data["sessionFile"])
    assert session_file.parent.resolve() == sessions
    assert sessions.is_dir()
    assert not session_file.exists(), "extension must not write an empty session transcript"
    identity_hash = hashlib.sha256(data["sessionId"].encode()).hexdigest()[:24]
    identity = json.loads((state / "main-identities" / f"{identity_hash}.json").read_text())
    assert identity["sessionId"] == data["sessionId"]
    assert identity["sessionFile"] == str(session_file.resolve())
    assert identity["cwd"] == str(cwd)
    assert any(r.get("method") == "setStatus" and r.get("statusKey") == "agent-notify"
               and r.get("statusText", "").startswith("notify: ") for r in records), records
    print("PASS installed Pi RPC startup with a missing session directory")
