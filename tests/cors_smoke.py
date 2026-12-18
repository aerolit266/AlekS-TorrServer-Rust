"""Isolated browser-origin contract checks. Usage: python3 cors_smoke.py binary"""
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


def main():
    with tempfile.TemporaryDirectory(prefix="aleks-cors-") as data:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        env = dict(os.environ, TORRSERVER_RS_BIND=f"127.0.0.1:{port}",
                   TORRSERVER_RS_DATA=data, TORRSERVER_RS_DHT="off",
                   TORRSERVER_RS_CORS_ORIGINS="https://lampa.mx,http://lampa.mx,file://mybylampa.tv-webos")
        with open(Path(data) / "server.log", "w") as log:
            proc = subprocess.Popen([str(Path(sys.argv[1]).resolve())], env=env, stdout=log, stderr=log)
            try:
                def req(path, method="GET", headers=None, body=None):
                    r = urllib.request.Request(base + path, data=body, headers=headers or {}, method=method)
                    try:
                        response = urllib.request.urlopen(r, timeout=5)
                    except urllib.error.HTTPError as error:
                        response = error
                    with response:
                        return response.status, response.headers, response.read()
                for _ in range(100):
                    try:
                        if req("/health/live")[0] == 200:
                            break
                    except OSError:
                        pass
                    time.sleep(.1)
                else:
                    raise RuntimeError("startup timeout")
                origin = {"Origin": "https://lampa.mx"}
                code, headers, _ = req("/torrents", "OPTIONS", {
                    **origin, "Access-Control-Request-Method": "POST",
                    "Access-Control-Request-Headers": "content-type"})
                assert code == 204 and headers["Access-Control-Allow-Origin"] == origin["Origin"]
                assert headers.get("Access-Control-Allow-Credentials") is None
                code, headers, body = req("/torrents", "POST", {**origin, "Content-Type": "text/plain"},
                                          b'{"action":"list"}')
                assert code == 200 and json.loads(body) == []
                assert headers["Access-Control-Allow-Origin"] == origin["Origin"]
                app_origin = {"Origin": "file://mybylampa.tv-webos"}
                code, headers, body = req("/settings", "POST", app_origin, b'{"action":"get"}')
                assert code == 200 and headers["Access-Control-Allow-Origin"] == app_origin["Origin"]
                for bad in ["https://evil.example", "null", "https://lampa.mx.evil.example", "file://other-app"]:
                    code, headers, _ = req("/settings", "POST", {"Origin": bad}, b'{"action":"get"}')
                    assert code == 403 and headers.get("Access-Control-Allow-Origin") is None
                assert req("/v1/plan", "OPTIONS", {**origin, "Access-Control-Request-Method": "POST"})[0] != 204
                print("CORS allowlist, preflight, rejection and route scope passed")
            finally:
                proc.terminate()
                proc.wait(timeout=10)


if __name__ == "__main__":
    main()
