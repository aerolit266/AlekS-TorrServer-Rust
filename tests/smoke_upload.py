"""Loopback integration smoke test with a synthetic, private torrent fixture."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def bencode(value):
    if isinstance(value, int):
        return b"i" + str(value).encode() + b"e"
    if isinstance(value, bytes):
        return str(len(value)).encode() + b":" + value
    if isinstance(value, dict):
        return b"d" + b"".join(bencode(k) + bencode(value[k]) for k in sorted(value)) + b"e"
    raise TypeError(type(value))


def main():
    binary = str(Path(sys.argv[1]).resolve())
    data = bytes(range(256)) * 1024
    piece_size = 16384
    info = {
        b"length": len(data), b"name": b"fixture.bin", b"piece length": piece_size,
        b"pieces": b"".join(hashlib.sha1(data[i:i + piece_size]).digest()
                             for i in range(0, len(data), piece_size)),
        b"private": 1,
    }
    torrent = bencode({b"info": info})
    infohash = hashlib.sha1(bencode(info)).hexdigest()
    with tempfile.TemporaryDirectory(prefix="aleks-torr-smoke-") as tmp:
        root = Path(tmp)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        env = dict(os.environ, TORRSERVER_RS_BIND=f"127.0.0.1:{port}",
                   TORRSERVER_RS_DATA=str(root), TORRSERVER_RS_DHT="off",
                   TORRSERVER_RS_DOWNLOAD_BPS="1048576", TORRSERVER_RS_UPLOAD_BPS="1048576")

        def request(path, body=None, headers=None, method=None):
            req = urllib.request.Request(base + path, data=body, headers=headers or {}, method=method)
            try:
                response = urllib.request.urlopen(req, timeout=20)
            except urllib.error.HTTPError as error:
                response = error
            with response:
                return response.status, response.headers, response.read()

        def start(log):
            proc = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError(f"server exited {proc.returncode}")
                try:
                    if request("/health/live")[0] == 200:
                        return proc
                except OSError:
                    pass
                time.sleep(0.1)
            proc.terminate()
            proc.wait()
            raise RuntimeError("server did not start")

        boundary = "aleks-test-boundary"

        def multipart(content, field="file"):
            return (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{field}\"; "
                    f"filename=\"fixture.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
                    .encode() + content + f"\r\n--{boundary}--\r\n".encode())

        headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
        for key in ("TORRSERVER_RS_DOWNLOAD_BPS", "TORRSERVER_RS_UPLOAD_BPS"):
            bad_env = dict(env, **{key: "0"})
            result = subprocess.run([binary], env=bad_env, capture_output=True, timeout=10)
            assert result.returncode != 0 and key.encode() in result.stderr, (key, result)
            print(key, "rejects zero", flush=True)

        with (root / "server.log").open("w+") as log:
            proc = start(log)
            try:
                for label, body in [("empty", multipart(b"")), ("wrong_field", multipart(torrent, "other")),
                                    ("invalid", multipart(b"not a torrent"))]:
                    status, _, _ = request("/v1/torrents/upload", body, headers)
                    assert status == 400, (label, status)
                    print(label, status, flush=True)
                status, _, _ = request("/v1/torrents/upload", multipart(b"x" * (8 * 1024 * 1024 + 1)), headers)
                assert status == 413, ("oversized", status)
                print("oversized", status, flush=True)
                status, _, body = request("/v1/torrents/upload", multipart(torrent), headers)
                assert status == 200, (status, body)
                print("upload", status, flush=True)
                status, _, body = request(f"/v1/torrents/{infohash}")
                assert status == 200, (status, body)
                status, hdr, body = request(f"/play/{infohash}/0", headers={"Range": "bytes=123-456"}, method="HEAD")
                assert status == 206 and not body, (status, len(body))
                assert hdr["Content-Range"] == f"bytes 123-456/{len(data)}"
                print("range HEAD", status, flush=True)
                status, hdr, body = request(f"/play/{infohash}/0", method="HEAD")
                assert status == 200 and int(hdr["Content-Length"]) == len(data) and not body
                status, _, _ = request(f"/play/{infohash}/0", headers={"Range": f"bytes={len(data)}-"})
                assert status == 416, status
                print("head 200; invalid range", status, flush=True)
                for _ in range(2):
                    status, _, body = request(f"/v1/torrents/{infohash}/pause", method="POST")
                    assert status == 200 and json.loads(body)["state"] == "paused", (status, body)
                status, _, _ = request("/v1/torrents/" + "0" * 40 + "/pause", method="POST")
                assert status == 404, status
                print("pause twice and unknown hash passed", flush=True)
            finally:
                proc.terminate()
                proc.wait(timeout=10)
            proc = start(log)
            try:
                status, _, body = request(f"/v1/torrents/{infohash}")
                assert status == 200, (status, body)
                print("restart persistence", status, flush=True)
                status, _, body = request("/torrents", json.dumps({"action": "get", "hash": infohash}).encode(),
                                           {"Content-Type": "application/json"})
                assert status == 200 and json.loads(body)["stat"] == 4, (status, body)
                for _ in range(2):
                    status, _, body = request(f"/v1/torrents/{infohash}/resume", method="POST")
                    assert status == 200 and json.loads(body)["state"] == "live", (status, body)
                print("paused state persisted; resume twice passed", flush=True)
            finally:
                proc.terminate()
                proc.wait(timeout=10)


if __name__ == "__main__":
    main()
