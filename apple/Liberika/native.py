"""Prepare or verify Weft's pinned Apple liberika native dependencies."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
UPSTREAM = "https://github.com/AimesSoft/liberika.git"
REVISION = "422de908b97eb47fb17789f3671fde4742c27c31"
PROFILE = "lgpl"
RECEIPT = "weft-native.json"
METADATA = "erika-native-deps.txt"
VERSIONS = {
    "ffmpeg": "8.1.2",
    "ffmpeg_patchset": "erika-android-mediacodec-v4-09b287972e13b879",
    "dav1d": "1.5.1",
    "zlib": "1.3.2",
    "libass": "0.17.5",
    "harfbuzz": "14.2.1",
    "freetype": "2.14.3",
    "fribidi": "1.0.16",
}
LIBRARIES = {
    "ffmpeg": "avcodec avdevice avfilter avformat avutil swresample swscale",
    "dav1d": "dav1d",
    "zlib": "z",
    "libass": "ass",
    "harfbuzz": "harfbuzz",
    "freetype": "freetype",
    "fribidi": "fribidi",
}

# Prebuilt slices are accepted without a local build receipt only for this
# exact source lock and these exact public headers and static archives.
PREBUILT_INPUT = "7d5069afa9166bfe868196b767aa8977df82650f6071f29f06047e344a937207"
PREBUILT = {
    "aarch64-apple-ios": "794a6d059e24fe365f3c728f5580973986f153c59513e9fef51fd39be243c275",
    "aarch64-apple-ios-macabi": "d6a3da979550674805c7207f7a1240ce30e99cd103d4d2ad00851d186ad38dbc",
    "aarch64-apple-ios-sim": "c94c46f3918eb20095176ec8585015689d1fccb2069aebda3a440f218812b98a",
    "aarch64-apple-tvos": "1aaa4eff20f7248a1b69cd455024f75b823549189a370de1c164bfe194ff7e0a",
    "aarch64-apple-tvos-sim": "bab7a66146200936f5f0ab7a935245e7c424f6e3c67dd4df812c2e1fad66a308",
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def fingerprint(values):
    return digest(json.dumps(values, sort_keys=True, separators=(",", ":")).encode())


def inputs():
    return {
        "repository": UPSTREAM,
        "revision": REVISION,
        "profile": PROFILE,
        "versions": VERSIONS,
        "sha256": {
            name: digest((HERE / name).read_bytes())
            for name in ("apple.sh", "catalyst.patch", "catalyst-video.patch")
        },
    }


def slice_digest(prefix, target):
    metadata = dict(line.split("=", 1) for line in (prefix / METADATA).read_text().splitlines())
    for key, value in dict(VERSIONS, profile=PROFILE, target=target).items():
        if metadata.get(key) != value:
            raise ValueError(f"{target}: expected {key}={value}")

    hashes = {}
    for dep, libraries in LIBRARIES.items():
        base = prefix / dep
        headers = [p for p in (base / "include").rglob("*") if p.is_file()]
        if not headers:
            raise ValueError(f"{target}: missing headers for {dep}")
        archives = list((base / "lib").glob("*.a"))
        for lib in libraries.split():
            required = base / "lib" / f"lib{lib}.a"
            if required not in archives:
                raise ValueError(f"missing static library {required}")
        for path in headers + archives:
            data = path.read_bytes()
            if not data or (path in archives and not data.startswith(b"!<arch>\n")):
                raise ValueError(f"invalid native input {path}")
            hashes[path.relative_to(prefix).as_posix()] = digest(data)
    return fingerprint(hashes)


def verify(directory, lock):
    target = directory.name
    receipt = directory / RECEIPT
    actual = slice_digest(directory / PROFILE, target)
    if receipt.exists():
        expected = {"target": target, "input_sha256": lock, "sha256": actual}
        if json.loads(receipt.read_text()) != expected:
            raise ValueError(f"{target}: stale source lock or changed native dependencies")
    elif lock != PREBUILT_INPUT or actual != PREBUILT[target]:
        raise ValueError(f"{target}: native dependencies do not match the source and content lock")
    return actual


def build(root, target, lock):
    # xtask patches FFmpeg in place for Catalyst. Never share the extracted
    # sources between targets, or with a developer's checkout.
    with tempfile.TemporaryDirectory(dir=root, prefix=".liberika-") as tmp:
        work = Path(tmp)
        src = work / "upstream"
        src.mkdir()

        def run(*args):
            subprocess.run(args, check=True, cwd=src, stdout=sys.stderr,
                           env=dict(os.environ, TMPDIR=tmp, GIT_NO_REPLACE_OBJECTS="1"))

        repo = os.environ.get("LIBERIKA_REPO")
        if repo:
            repo = Path(repo).resolve(strict=True)
        else:
            repo = work / "repo.git"
            run("git", "init", "--bare", repo)
            run("git", "-C", repo, "fetch", "--depth=1", UPSTREAM, REVISION)
        archive = work / "source.tar"
        run("git", "-C", repo, "archive", "-o", archive, REVISION)
        run("tar", "-xf", archive)
        run(HERE / "apple.sh", target)
        dist = src / "third_party/dist" / target / PROFILE
        staged = work / target
        prefix = staged / PROFILE
        prefix.mkdir(parents=True)
        # Publish only the link inputs. pkg-config files contain build paths.
        for dep in LIBRARIES:
            shutil.copytree(dist / dep / "include", prefix / dep / "include")
            (prefix / dep / "lib").mkdir()
            for lib in (dist / dep / "lib").glob("*.a"):
                shutil.copyfile(lib, prefix / dep / "lib" / lib.name)
        metadata = (dist / METADATA).read_text().replace(str(dist), str(root / target / PROFILE))
        (prefix / METADATA).write_text(metadata)
        receipt = {"target": target, "input_sha256": lock, "sha256": slice_digest(prefix, target)}
        (staged / RECEIPT).write_text(json.dumps(receipt, sort_keys=True) + "\n")
        staged.rename(root / target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "verify"))
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--target", action="append", choices=sorted(PREBUILT), required=True)
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    if not args.root.is_absolute():
        parser.error("--root must be absolute")
    source = inputs()
    lock = fingerprint(source)
    slices = {}
    for target in sorted(set(args.target)):
        directory = args.root / target
        if not directory.exists():
            if args.action == "verify" or args.offline:
                raise ValueError(f"missing native slice {directory}")
            args.root.mkdir(parents=True, exist_ok=True)
            build(args.root, target, lock)
        slices[target] = verify(directory, lock)
    print(json.dumps({"inputs": source, "input_sha256": lock, "slices": slices}, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(f"liberika: {exc}")
