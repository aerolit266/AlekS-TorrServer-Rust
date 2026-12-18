"""Package a compiled server and its checksum without requiring platform shell tools."""
import argparse
import hashlib
from pathlib import Path
import zipfile

parser = argparse.ArgumentParser()
parser.add_argument("--binary", required=True, type=Path)
parser.add_argument("--platform", required=True)
parser.add_argument("--output", default="dist", type=Path)
args = parser.parse_args()
if not args.binary.is_file() or not all(c.isalnum() or c in "-_." for c in args.platform):
    parser.error("invalid binary or platform")
version = (Path(__file__).resolve().parents[1] / "VERSION").read_text().strip()
if not version or not all(c.isalnum() or c in "-_." for c in version):
    parser.error("invalid version")
args.output.mkdir(parents=True, exist_ok=True)
archive = args.output / f"AlekS-TorrServer-{version}-{args.platform}.zip"
name = "aleks-torrserver-rs.exe" if args.binary.suffix.lower() == ".exe" else "aleks-torrserver-rs"
with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
    z.write(args.binary, name)
    z.writestr("VERSION", version + "\n")
    z.writestr("README.txt", "Start the executable on loopback by default. See the project README for configuration.\n")
digest = hashlib.sha256(archive.read_bytes()).hexdigest()
archive.with_suffix(archive.suffix + ".sha256").write_text(f"{digest}  {archive.name}\n")
print(archive)
