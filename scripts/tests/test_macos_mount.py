#!/usr/bin/env python3
"""Exercise the built pnafs binary on a real macOS mount."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


def run(*args, **kwargs):
    return subprocess.run(args, check=True, timeout=30, **kwargs)


def mount_entry(point):
    entries = run("/sbin/mount", capture_output=True, text=True).stdout
    return next((line for line in entries.splitlines() if f" on {point} (" in line), None)


def start_mount(binary, archive, point, log, write=False):
    command = [binary, "-vv", "mount"]
    if write:
        command.append("--write")
    with log.open("ab") as output:
        return subprocess.Popen(
            command + [archive, point], stdout=output, stderr=subprocess.STDOUT
        )


def wait_for_mount(process, point, backend):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"pnafs exited before mounting: {process.returncode}")
        entry = mount_entry(point)
        if entry is not None:
            print(entry, flush=True)
            options = entry.rsplit(" (", 1)[1].removesuffix(")").split(", ")
            if backend == "fskit":
                if options[0] != "macfuse" or "fskit" not in options:
                    raise RuntimeError(f"not a macFUSE FSKit mount: {entry}")
            elif options[0] != "nfs":
                raise RuntimeError(f"not an NFS mount: {entry}")
            return
        time.sleep(0.25)
    raise TimeoutError("pnafs did not register a real mount within 30 seconds")


def stop_mount(process, point):
    run("/sbin/umount", point)
    if process.wait(timeout=30) != 0:
        raise RuntimeError(f"pnafs exited with {process.returncode} on unmount")
    if mount_entry(point) is not None:
        raise RuntimeError("mount remained present after unmount")


def check_bytes(file, expected):
    if file.read_bytes() != expected:
        raise AssertionError(f"content mismatch: {file}")


def main():
    binary = Path(sys.argv[1]).resolve(strict=True)
    backend = sys.argv[2]
    if sys.platform != "darwin" or backend not in {"fskit", "nfs"}:
        raise RuntimeError("this test requires macOS and an explicit backend")

    work = Path(tempfile.mkdtemp(prefix="pnafs-mount-")).resolve()
    archive = work / "test.pna"
    point = work / "mount"
    log = work / "pnafs.log"
    point.mkdir()
    child = None
    try:
        seed = b"pnafs macOS fixture\n"
        data = b"written through the macOS mount\x00\xff\n"
        (work / "seed.txt").write_bytes(seed)
        run("pna", "create", "--file", archive, "seed.txt", cwd=work)
        child = start_mount(binary, archive, point, log, write=True)
        wait_for_mount(child, point, backend)
        check_bytes(point / "seed.txt", seed)
        with (point / "written.bin").open("xb") as stream:
            stream.write(data)
            stream.flush()
            if backend == "nfs":
                os.fsync(stream.fileno())
        check_bytes(point / "written.bin", data)
        stop_mount(child, point)
        child = None

        extracted = work / "extracted"
        run("pna", "extract", "--file", archive, "--out-dir", extracted)
        check_bytes(extracted / "seed.txt", seed)
        check_bytes(extracted / "written.bin", data)
        child = start_mount(binary, archive, point, log)
        wait_for_mount(child, point, backend)
        check_bytes(point / "seed.txt", seed)
        check_bytes(point / "written.bin", data)
        stop_mount(child, point)
        child = None
        print(f"PASS: macOS {backend} mount, read, write, unmount and reopen", flush=True)
    finally:
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
        if mount_entry(point) is not None:
            subprocess.run(["/sbin/umount", "-f", point], timeout=15, check=False)
        if log.exists():
            print(log.read_text(errors="replace"), end="", flush=True)
        if mount_entry(point) is None:
            shutil.rmtree(work)
        else:
            print(f"mount remains present; left the temporary directory at {work}")


if __name__ == "__main__":
    main()
