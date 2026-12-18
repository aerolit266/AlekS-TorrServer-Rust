"""Loopback HTTP contract checks for the supported /torrents actions."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import queue
import stat
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import urllib.parse
import time
import urllib.error
import urllib.request

HASH = "d1c47e9587dda898e46f438094edae3294bcee8a"
TORRENT = Path(__file__).with_name("fixtures").joinpath("private.torrent").read_bytes()


def main():
    binary = str(Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="aleks-compat-") as root:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        env = dict(os.environ, TORRSERVER_RS_BIND=f"127.0.0.1:{port}",
                   TORRSERVER_RS_DATA=root, TORRSERVER_RS_DHT="off")

        def request(path, data=None, content_type="application/json"):
            req = urllib.request.Request(base + path, data=data,
                                         headers={"Content-Type": content_type})
            try:
                response = urllib.request.urlopen(req, timeout=15)
            except urllib.error.HTTPError as error:
                response = error
            with response:
                return response.status, response.read()

        def action(**fields):
            return request("/torrents", json.dumps(fields).encode())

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
            raise RuntimeError("startup timeout")

        announces = queue.Queue()

        class Tracker(BaseHTTPRequestHandler):
            def do_GET(self):
                announces.put(True)
                body = b"d8:intervali60e5:peers0:e"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        tracker = ThreadingHTTPServer(("127.0.0.1", 0), Tracker)
        thread = threading.Thread(target=tracker.serve_forever, daemon=True)
        thread.start()
        tracker_url = f"http://127.0.0.1:{tracker.server_port}/announce"
        with (Path(root) / "server.log").open("w+") as log:
            proc = start(log)
            try:
                code, body = request("/download/1")
                assert code == 200 and len(body) == 1024 * 1024, (code, len(body))
                assert request("/download/0")[0] == 400
                assert request("/download/513")[0] == 400
                code, settings = request("/settings", b'{"action":"get"}')
                assert code == 200 and "DisableDHT" in json.loads(settings)
                assert json.loads(request("/gst/settings")[1])["built_in"] is False
                assert request("/settings", b'{"action":"set"}')[0] == 501
                print("speed test size and bounds passed")
                code, body = action(action="list")
                assert code == 200 and json.loads(body) == [], (code, body)
                code, body = request("/torrents", b'{"action":"list","link":null,"data":null}', "text/plain")
                assert code == 200 and json.loads(body) == [], (code, body)
                print("native JSON without JSON content type and nullable fields passed")
                boundary = "aleks-compat-test"
                upload = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="test.torrent"\r\n'
                          'Content-Type: application/x-bittorrent\r\n\r\n').encode()
                upload += TORRENT + f"\r\n--{boundary}--\r\n".encode()
                code, body = request("/v1/torrents/upload", upload, f"multipart/form-data; boundary={boundary}")
                assert code == 200, (code, body)
                code, body = action(action="add", link=f"magnet:?xt=urn:btih:{HASH}", title="Test", category="movie")
                assert code == 200 and json.loads(body)["hash"] == HASH, (code, body)
                status = json.loads(body)
                assert isinstance(status["download_speed"], int) and isinstance(status["upload_speed"], int)
                code, cache = request("/cache", json.dumps({"action": "get", "hash": HASH}).encode())
                cache = json.loads(cache)
                assert code == 200 and cache["Hash"] == HASH and cache["Torrent"]["hash"] == HASH
                assert cache["PiecesCount"] > 0 and cache["PiecesLength"] > 0
                assert isinstance(cache["Torrent"]["active_peers"], int)
                assert request("/cache", b'{"action":"bad"}')[0] == 400
                print("cache state and peer metrics passed")
                stat_path = "/stream/test.mkv?" + urllib.parse.urlencode({"link": HASH}) + "&stat"
                code, stream_stat = request(stat_path)
                stream_stat = json.loads(stream_stat)
                assert code == 200 and stream_stat.get("hash") == HASH, (code, stream_stat)
                assert isinstance(stream_stat["download_speed"], int) and "active_peers" in stream_stat
                print("stream stat format passed")
                code, body = action(action="get", hash=HASH)
                status = json.loads(body)
                assert code == 200 and status["title"] == "Test" and status["torrent_size"] == 2097152, (code, body)
                assert status["file_stats"][0]["length"] == 2097152
                code, body = action(action="set", hash=HASH, title="Updated", category="series", poster="poster", data="opaque")
                assert code == 200, (code, body)
                code, body = action(action="list")
                assert code == 200 and json.loads(body)[0]["title"] == "Updated", (code, body)
                for action_name in ("rem", "drop", "wipe"):
                    code, _ = action(action=action_name, hash=HASH)
                    assert code == 501, (action_name, code)
                assert action(action="get", hash="invalid")[0] == 400
                assert action(action="get", hash="0" * 40)[0] == 404
                assert action(action="unknown")[0] == 400
                pending_hash = "1" * 40
                link = f"magnet:?xt=urn:btih:{pending_hash}&tr=" + urllib.parse.quote(tracker_url, safe="")
                code, body = action(action="add", link=link, title="Pending")
                assert code == 200 and json.loads(body)["hash"] == pending_hash, (code, body)
                code, body = action(action="get", hash=pending_hash)
                assert code == 200 and json.loads(body)["title"] == "Pending", (code, body)
                code, body = action(action="add", link=link, title="Pending updated")
                assert code == 200 and json.loads(body)["title"] == "Pending updated", (code, body)
                code, body = action(action="list")
                assert code == 200 and pending_hash in {item["hash"] for item in json.loads(body)}
                announces.get(timeout=10)
                journal = Path(root) / "pending-additions.json"
                assert pending_hash in json.loads(journal.read_text())
                if os.name == "posix":
                    assert stat.S_IMODE(journal.stat().st_mode) & 0o077 == 0
                print("fresh magnet, add/get/list/set, invalid requests and disabled removals passed", flush=True)
            finally:
                proc.kill()
                proc.wait(timeout=10)
            while not announces.empty():
                announces.get_nowait()
            proc = start(log)
            try:
                code, body = action(action="get", hash=HASH)
                status = json.loads(body)
                assert code == 200 and status["title"] == "Updated" and status["data"] == "opaque", (code, body)
                code, body = action(action="get", hash=pending_hash)
                assert code == 200 and json.loads(body)["title"] == "Pending updated", (code, body)
                announces.get(timeout=15)
                print("metadata and pending tracker request recovered after crash", flush=True)
            finally:
                proc.terminate()
                proc.wait(timeout=10)
                tracker.shutdown()
                tracker.server_close()
                thread.join(timeout=5)

        invalid = Path(root) / "invalid-journal"
        invalid.mkdir()
        (invalid / "pending-additions.json").write_text('{"broken":')
        result = subprocess.run([binary], env=dict(env, TORRSERVER_RS_DATA=str(invalid)),
                                capture_output=True, timeout=10)
        assert result.returncode != 0
        assert (invalid / "pending-additions.json").read_text() == '{"broken":'
        print("corrupt journal rejected without modification", flush=True)


if __name__ == "__main__":
    main()
