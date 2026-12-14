"""Drive the same journal disk through Docker, VMM, and back to Docker."""
import contextlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

flowctl, directory = sys.argv[1:]
work = Path(directory)
fixture = Path(__file__).resolve().parent
(work / "probe").mkdir(parents=True)
shutil.copy(fixture / "derivation.py", work / "probe/__init__.py")
shutil.copy(fixture.parent / "capture/pyproject.toml", work)
source = "acmeCo/vmm-python/commands"
probe = "acmeCo/vmm-python/probe"


def run(*args, check=True):
    result = subprocess.run([flowctl, *args], capture_output=True, text=True, timeout=240)
    if check and result.returncode:
        raise RuntimeError(f"{args}: {result.stdout}\n{result.stderr}")
    return result.stdout if result.returncode == 0 else ""


def capture(word):
    return {"captures": {"acmeCo/vmm-python/commands-source": {
        "endpoint": {"connector": {"image": "ghcr.io/estuary/source-hello-world:dev", "config": {"rate": 1}}},
        "bindings": [{"resource": {"name": "commands", "prefix": word + " {}"}, "target": source}],
    }}}


def task(vmm):
    derive = {
        "using": {"python": {"files": ["pyproject.toml", "probe/__init__.py"]}},
        "persistentDisk": {}, "vmm": vmm,
        "shards": {"flags": {"enable-runtime-v2": "true", "custom-image-tag": "local"}},
        "transforms": [{"name": "input", "source": source, "shuffle": "any"}],
    }
    if vmm:
        derive["egress"] = {"hosts": ["pypi.org", "files.pythonhosted.org"]}
    return {"collections": {probe: {
        "schema": {"type": "object", "properties": {"value": {"type": "integer"}}, "required": ["value"]},
        "key": ["/value"], "derive": derive,
    }}}


def publish(catalog, value):
    path = work / "flow.json"
    path.write_text(json.dumps(catalog))
    run("catalog", "publish", "--source", str(path), "--auto-approve")
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        logs = run("logs", "--task", probe, check=False)
        assert "AssertionError" not in logs, logs[-6000:]
        if value in (2, 5):
            if f"probe flushed {value} before exit" in logs and "shard failed" in logs:
                return
        else:
            lines = run("collections", "read", "--collection", probe, check=False).splitlines()
            for doc in map(json.loads, lines):
                if (doc[1] if isinstance(doc, list) else doc)["value"] == value:
                    return
        time.sleep(2)
    raise RuntimeError(f"waiting for {value}: {logs[-6000:]}")


# Give Docker the same local image the suite built in Podman.
image = "ghcr.io/estuary/derive-python:local"
with contextlib.ExitStack() as cleanup, tempfile.TemporaryFile() as archive:
    prior = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", image],
                           capture_output=True, text=True)
    subprocess.run(["sudo", "-n", "podman", "save", "--format", "docker-archive", image],
                   stdout=archive, check=True)
    archive.seek(0)
    subprocess.run(["docker", "load"], stdin=archive, check=True)
    restore = ["tag", prior.stdout.strip(), image] if prior.returncode == 0 else ["image", "rm", image]
    cleanup.callback(subprocess.run, ["docker", *restore], check=True)

    initial = task(False)
    initial["import"] = ["commands.flow.yaml"]
    schema = (fixture.parent / "greetings.flow.yaml").read_text()
    (work / "commands.flow.yaml").write_text(schema.replace("greetings", "commands"))
    publish(initial | capture("first"), 1)
    publish(capture("second"), 2)

    # Each catalog test gets a fresh volume on shard zero and no disk on shard one.
    path = work / "test.json"
    steps = [
        {"ingest": {"collection": source, "documents": [{"ts": "2000-01-01T00:00:00Z", "message": "ephemeral"}]}},
        {"verify": {"collection": probe, "documents": [{"value": 7}]}},
    ]
    path.write_text(json.dumps(task(True) | {"tests": {"acmeCo/vmm-python/ephemeral": {"steps": steps}}}))
    for _ in range(2):
        logs = run("catalog", "test", "--source", str(path))
        assert "probe opened empty persist" in logs and "probe has no persist mount" in logs, logs

    publish(task(True), 3)
    publish(capture("third"), 4)
    publish(capture("fourth"), 5)
    publish(task(False), 6)
