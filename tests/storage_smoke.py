"""Run against a built binary: python3 tests/storage_smoke.py path/to/binary."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def main():
    with tempfile.TemporaryDirectory() as data:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = dict(os.environ, TORRSERVER_RS_DATA=data,
                   TORRSERVER_RS_BIND=f"127.0.0.1:{port}",
                   TORRSERVER_RS_DHT="off",
                   TORRSERVER_RS_MIN_FREE_BYTES=str(2**64 - 1))
        proc = subprocess.Popen([sys.argv[1]], env=env, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        try:
            base = f"http://127.0.0.1:{port}"
            for _ in range(100):
                try:
                    urllib.request.urlopen(base + "/health/live", timeout=1).close()
                    break
                except (OSError, urllib.error.URLError):
                    if proc.poll() is not None:
                        raise RuntimeError("server exited")
                    time.sleep(0.1)
            else:
                raise RuntimeError("server did not start")
            with urllib.request.urlopen(base + "/tv", timeout=2) as response:
                page = response.read().decode("utf-8")
                assert "AlekS TorrServer" in page and "/torrents" in page
            try:
                urllib.request.urlopen(base + "/health/storage", timeout=2)
                raise AssertionError("expected 507")
            except urllib.error.HTTPError as error:
                assert error.code == 507
                assert json.load(error)["writes_allowed"] is False
            req = urllib.request.Request(base + "/v1/torrents",
                data=json.dumps({"source": "a" * 40}).encode(),
                headers={"Content-Type": "application/json"})
            try:
                urllib.request.urlopen(req, timeout=2)
                raise AssertionError("expected 507 on add")
            except urllib.error.HTTPError as error:
                assert error.code == 507
            with urllib.request.urlopen(base + "/health/resources", timeout=2) as response:
                assert len(json.load(response)["samples"]) <= 120
            print("storage guard and resource endpoints PASS")
        finally:
            proc.terminate()
            proc.wait(timeout=10)


if __name__ == "__main__":
    main()
