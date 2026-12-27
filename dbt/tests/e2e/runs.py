"""Running dbt on a copy of a project, as a user would: the command, in a process of its own."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).parent
DBT = Path(sys.executable).parent / "dbt"
TOKEN = "local-test-token"


def copy_project(name, root, target):
    """The project `name` in the new folder `root`, with `target` as its profile's."""
    shutil.copytree(HERE / name, root)
    # JSON is YAML.
    outputs = {"wcol": {"type": "wcol", "threads": 4, **target}}
    (root / "profiles.yml").write_text(json.dumps({"wcol_shop": {"target": "wcol", "outputs": outputs}}))
    return root


def start(project, *args, cwd=None, output="target", **variables):
    """Start dbt, which writes what it keeps of the run to the project's folder `output`."""
    command = [DBT, "--no-use-colors", *args, "--project-dir", project, "--profiles-dir", project]
    if variables:
        command += ["--vars", json.dumps(variables)]
    env = {**os.environ, "WCOL_API_TOKEN": TOKEN, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_TARGET_PATH": str(project / output)}
    pipe = subprocess.PIPE
    return subprocess.Popen(command, cwd=cwd or project, env=env, stdout=pipe, stderr=subprocess.STDOUT, text=True)


def dbt(project, *args, cwd=None, **variables):
    """Run dbt. Its exit code, what it printed, and each node's status and message by name."""
    results = project / "target/run_results.json"
    results.unlink(missing_ok=True)
    ran = start(project, *args, cwd=cwd, **variables)
    printed, _ = ran.communicate(timeout=120)
    nodes = {}
    if results.exists():
        for result in json.loads(results.read_text())["results"]:
            kind, _, name = result["unique_id"].split(".")[:3]
            nodes[name if kind != "source" else result["unique_id"]] = (result["status"], result["message"] or "")
    return ran.returncode, printed, nodes
