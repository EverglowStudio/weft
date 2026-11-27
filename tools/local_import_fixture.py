"""Build local-import and identify the native executable and provider artifact from the same package."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess


def receipt(manifest, messages):
    binary, = (m for m in messages if m["reason"] == "compiler-artifact"
               and m["manifest_path"] == str(manifest) and m["target"]["name"] == "weft-local-import"
               and "bin" in m["target"]["kind"] and m["executable"])
    executable = Path(binary["executable"])
    artifact, = {value for m in messages if m["reason"] == "build-script-executed"
                 and m["package_id"] == binary["package_id"]
                 for key, value in m["env"] if key == "WEFT_LOCAL_IMPORT_ARTIFACT"}
    if not (executable.is_file() and os.access(executable, os.X_OK) and re.fullmatch(r"local-import:[0-9a-f]{64}", artifact)):
        raise ValueError("invalid local-import executable or artifact identity")
    with executable.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"executable": str(executable), "artifact": artifact, "manifest": str(manifest), "sha256": digest}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shell", action="store_true", help="emit the environment used by native contract tests")
    manifest = Path(__file__).resolve().parents[1] / "plugins/local-import/Cargo.toml"
    shell = parser.parse_args().shell
    output = subprocess.check_output(["cargo", "build", "--manifest-path", str(manifest), "--locked", "--bin",
                                      "weft-local-import", "--message-format=json-render-diagnostics"],
                                     cwd=manifest.parent, text=True)
    result = receipt(manifest, [json.loads(line) for line in output.splitlines()])
    if shell:
        print("export WEFT_LOCAL_IMPORT_EXECUTABLE=" + shlex.quote(result["executable"]))
        print("export WEFT_LOCAL_IMPORT_ARTIFACT=" + shlex.quote(result["artifact"]))
    else:
        print(json.dumps(result))
