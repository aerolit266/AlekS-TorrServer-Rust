"""Regenerate the synthetic private torrent used by peer_transfer.rs."""
import hashlib
from pathlib import Path
from smoke_upload import bencode

x = 0x12345678
data = bytearray()
for _ in range(2_097_152):
    x ^= (x << 13) & 0xFFFFFFFF
    x ^= x >> 17
    x ^= (x << 5) & 0xFFFFFFFF
    x &= 0xFFFFFFFF
    data.append(x & 255)
piece_length = 65_536
info = {
    b"length": len(data), b"name": b"fixture.bin", b"piece length": piece_length,
    b"pieces": b"".join(hashlib.sha1(data[i:i + piece_length]).digest()
                         for i in range(0, len(data), piece_length)),
    b"private": 1,
}
Path(__file__).with_name("fixtures").joinpath("private.torrent").write_bytes(bencode({b"info": info}))
print(hashlib.sha1(bencode(info)).hexdigest())

# Public fixture permits BEP 9 metadata exchange with the loopback seed.
del info[b"private"]
Path(__file__).with_name("fixtures").joinpath("public.torrent").write_bytes(bencode({b"info": info}))
print(hashlib.sha1(bencode(info)).hexdigest())
