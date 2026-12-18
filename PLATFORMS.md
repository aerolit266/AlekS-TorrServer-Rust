# Platform builds

The Platform builds workflow creates downloadable artifacts on pushes to main.
When required builds succeed it publishes a prerelease for the version in VERSION.
The release contains only successfully built experimental targets. Check the
workflow for failed optional builds and verify SHA-256 files before use.

| Platform | Output | Status |
| --- | --- | --- |
| Ubuntu / Debian x86-64, ARM64 | Linux GNU ZIP | Native CI build and unit tests |
| Windows x86, x86-64, ARM64 | Windows MSVC ZIP | Native CI build and unit tests |
| macOS Intel, Apple Silicon | macOS ZIP | Native CI build and unit tests |
| Linux musl x86-64, ARM64 | Static binary ZIP | CI build and ELF interpreter check |
| OpenWrt 24.10.0 MediaTek Filogic | IPK | SDK package, aarch64_cortex-a53 |
| Android ARM64, ARMv7 | Standalone executable ZIP | Experimental cross build, API 24+ |
| Linux ARMv7 soft ABI, hardfloat, x86, RISC-V 64 | Standalone executable ZIP | Experimental cross build |
| LG webOS TV | Launcher IPK | Connects to the server's /tv page |
| Docker | Dockerfile | CI build and HTTP smoke test |

The webOS IPK is a remote client launcher. It does not contain a native torrent
server. A native server on a rooted TV requires matching the actual CPU, libc,
ABI and available storage, plus device testing. The generic ARMv7 builds are
experimental Linux binaries. The webOS launcher and HTML video codecs have not
been verified on a TV.

OpenWrt packages target the specified SDK and architecture. Check the installed
firmware's release and package architecture before installation. The package
installs disabled and binds to loopback by default. Configure a mounted external
volume under /mnt/<volume>/ before enabling the service. It does not modify
firewall rules. Do not expose the HTTP service to the Internet without an
authenticated reverse proxy. Other OpenWrt releases and architectures require
their matching SDK and package format.

The Android archives are command-line executables, not APKs. They require a
compatible Android execution environment. Device tests are still needed.

For Docker, build with `docker build -t aleks-torrserver .` and publish only to
a trusted host interface, for example `-p 127.0.0.1:8090:8090`. Mount a
writable data volume at /data owned by UID 10001.

For TV use, install the launcher through the supported webOS developer workflow,
enter the server's reachable HTTP(S) address, and open the TV interface. Lampa
can also connect directly to the server's TorrServer-compatible API.
