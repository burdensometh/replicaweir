#!/usr/bin/env python3
"""Exercise the installed services in a new fixture directory."""

import pathlib
import subprocess
import sys


def run(binary, *args, expect=0):
    argv = [str(binary), *map(str, args)]
    result = subprocess.run(argv, capture_output=True, text=True, timeout=15, check=False)
    print(f"$ {argv!r} -> {result.returncode}")
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, file=sys.stderr, end="")
    assert result.returncode == expect, result
    return result.stdout


class Service:
    def __init__(self, binary, kind, root):
        command = [str(binary), f"serve-{kind}", str(root), "127.0.0.1:0"]
        print(f"$ {command!r}", flush=True)
        self.process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
        line = self.process.stdout.readline().strip()
        print(line)
        marker = f"ready {kind} "
        if not line.startswith(marker):
            self.close()
            raise RuntimeError(f"server did not start: {line!r}")
        self.address = line.removeprefix(marker)

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
        status = self.process.wait(timeout=8)
        print(f"service pid={self.process.pid} exit={status}")
        self.process.stdout.close()


def point_fields(text, field="point"):
    result = dict(token.split("=", 1) for token in text.splitlines()[0].split())
    return result[field].split(":")


def demo(binary, root):
    root.mkdir()
    main = replica = new_main = old = None
    source_dir, standby_dir, package = (root / name for name in ("source", "replica", "old-seed"))
    config = root / "window.v1"
    receipt = root / "handoff.v1"
    run(binary, "init-primary", source_dir, "main-v1")
    try:
        main = Service(binary, "primary", source_dir)
        source = main.address
        run(binary, "commit", source, "put", "6100", "ff00", "put", "62", "", "put", "63", "31")
        assert "chunks=3" in run(binary, "export-seed", source, package, 1)
        assert "complete=true" in run(binary, "seed-check", package)
        run(binary, "window-write", config, 2)
        assert "format=v1 entries=2" in run(binary, "window-read", config)
        run(binary, "init-standby", standby_dir, "reader-a", package)
        replica = Service(binary, "standby", standby_dir)
        run(binary, "commit", source, "put", "6100", "5500", "delete", "63", "put", "64", "6e6577")
        head = run(binary, "commit", source, "put", "65", "6c617465")
        tip = point_fields(head)
        assert tip[:2] == ["main-v1", "3"]
        report = run(binary, "sync", replica.address, source, config, 1)
        assert "pending=1" in report
        assert point_fields(report, "applied")[1] == "2"
        assert point_fields(report, "durable")[1] == "3"
        assert "receive_lag=0 apply_lag=1" in run(binary, "lag", source, replica.address)
        assert "rows=0" in run(binary, "read", replica.address, "latest", "key", "65")
        assert "changed=0 only_source=0 only_replica=0" in run(binary, "compare-live", source, replica.address, 1)

        # read-wait for the tip that is durable in the inbox but not applied
        # yet: the deadline report must name the requested and applied points.
        waited = subprocess.run(
            [str(binary), "read-wait", replica.address, *tip, "200", "latest", "key", "65"],
            capture_output=True, text=True, timeout=15, check=False,
        )
        print(f"$ read-wait ... -> {waited.returncode}")
        if waited.stdout:
            print(waited.stdout, end="")
        if waited.stderr:
            print(waited.stderr, file=sys.stderr, end="")
        assert waited.returncode == 1, waited
        assert "wait-timeout" in waited.stderr, waited.stderr
        assert f"requested point {tip[0]}:{tip[1]}:{tip[2]}" in waited.stderr, waited.stderr
        assert "current applied point main-v1:2:" in waited.stderr, waited.stderr

        replica.close()
        replica = None
        assert "state=pending-apply" in run(binary, "verify-archive", "standby", standby_dir)
        assert "6100\t5500" in run(binary, "read-disk", "standby", standby_dir)
        run(binary, "read-disk", "standby", standby_dir, "at", "main-v1", 3, expect=1)

        # Keep the pre-apply v1 directory as authored by the original writer.
        # Continue on a different copy so the evidence still contains the window.
        import shutil
        active_dir = root / "replica-active"
        shutil.copytree(standby_dir, active_dir)
        replica = Service(binary, "standby", active_dir)
        assert "pending=1" in run(binary, "standby-status", replica.address)
        assert "reached=true" in run(binary, "follow", replica.address, source, config, 1, 3, 0)
        assert "65\t6c617465" in run(binary, "read", replica.address, "latest", "key", "65")
        # The floor tip is now applied; read-wait returns its snapshot immediately.
        assert "65\t6c617465" in run(
            binary, "read-wait", replica.address, *tip, "2000", "latest", "key", "65"
        )
        assert "apply_lag=0" in run(binary, "lag", source, replica.address)
        replica.close()
        replica = None
        run(binary, "fence", source, "reader-a", "child-v1", *tip, receipt)
        run(binary, "commit", source, "put", "7a", "00", expect=1)
        run(binary, "promote", active_dir, source, receipt, "after-primary", expect=75)
        assert run(binary, "role", active_dir).strip() == "role=standby"
        run(binary, "promote", active_dir, source, receipt)
        assert "role=primary" in run(binary, "role", active_dir)
        new_main = Service(binary, "primary", active_dir)
        assert f"parent={':'.join(tip)}" in run(binary, "primary-status", new_main.address)
        assert point_fields(run(binary, "commit", new_main.address, "put", "66", "6272616e6368"))[:2] == ["child-v1", "4"]
        assert "66\t6272616e6368" in run(binary, "read", new_main.address, "latest", "key", "66")

        main.close()
        main = None
        old = Service(binary, "primary", source_dir)
        assert "fenced=true" in run(binary, "primary-status", old.address)
        run(binary, "commit", old.address, "put", "7a", "00", expect=1)
        print("demo passed")
    finally:
        for server in (new_main, replica, main, old):
            if server is not None:
                server.close()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: demo.py BINARY NEW_FIXTURE_DIR")
    demo(pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve())
