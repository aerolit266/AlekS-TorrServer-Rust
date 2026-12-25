# Test evidence

2026-12-25: source inventory completed through GitHub. No new build or functional test run in this session. README reports loopback/LAN rolling transfer, seek and reopen after 45 seconds; historical report, not independently verified here. Real 4K endurance, 68 MB RSS, native IPK and cleanup remain unverified.

ElasticWindow: source changes committed, regression tests authored but not executed. Calculated 4 to 16 MiB window is not a measured playback improvement.

2026-12-25: GitHub Actions run 51783246880 completed successfully. cargo test --locked --lib, ram_reopen_idle and ram_variable_bandwidth commands all reported success. Individual test counts and detailed logs not inspected. No physical LG test.

2026-12-25: run 51784052966 logs inspected: library 56 passed, 4 ignored, 0 failed (0.14 s); idle reopen 1 passed (57.22 s); variable bandwidth 1 passed (9.51 s). These are test durations, not playback latency. Run 51784053036 both ARMv7 release builds, ELF report generation and artifact uploads succeeded. No device acceptance.

## Native ABI experiments
GNU run 51784836323: both builds passed. Soft ABI ELF 16898420 bytes, interpreter /lib/ld-linux.so.3; hardfloat ELF 16717528 bytes, interpreter /lib/ld-linux-armhf.so.3. Both require GLIBC_2.38 symbols. Device compatibility unknown.
Musl run 51785341297 failed at link: AWS-LC C objects compiled against GNU headers referenced __memcpy_chk, __isoc23_strtol and time64 symbols absent from musl. No ELF or QEMU pass. Preserve this negative result. Commit fba3ed45 switches to Zig 0.14.1 and cargo-zigbuild 0.19.8; run 51786409130 still at toolchain setup at last check. No security features disabled.

2026-12-25: static ARMv7 musl candidate run 51786409130 succeeded (Zig 0.14.1, Rust 1.88); ELF checks rejected dynamic dependencies, QEMU HTTP /health/live passed. Artifact 17849376407. Owner extracted binary on Windows: 11517024 bytes; SHA256SUMS comparison returned True. RAM regression run 51786408992 succeeded. Native webOS IPK and physical TV acceptance remain pending; 32 MiB payload budget is not total RSS.


### 2026-12-25 — physical LG diagnostic candidate
Static ARMv7 run 51799494827 built successfully. Physical LG/Lampa playback FAIL. With elastic cap 64 MiB, minimum 32 MiB, storage reserve 64 MiB, HTTP 409 explicitly reports `experimental rolling mode permits one active stream per torrent`. First session delivered 2359296 bytes, first byte 2413 ms; second delivered zero; both interrupted. Sampled peak RSS 34390016 bytes, not a sustained playback benchmark. Storage health allowed writes; stopped test directory 68 KiB with empty downloads before diagnostic run. Native IPK installation remains unverified. Next: coordinate concurrent range admission and retirement, test overlapping readers and byte integrity under bounded RAM before TV retest. Do not remove single-reader guard without proving retirement safety. Additional causes of player failure remain possible.
