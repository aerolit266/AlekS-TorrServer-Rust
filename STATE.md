# AlekS RustStream — state

Updated: 2026-12-25. Working branch: develop/lg-idle-reopen. Base package version: 0.1.0-r1.28. Independent native Rust streaming server; do not confuse with MatriX/TorrServer.

## Verified source inventory
Patched librqbit 9.1.0, rolling RAM storage, elastic budget, fair admission, SmartBuffer and planner hook exist. RAM mode is opt-in (elastic); default payload budget 32 MiB when enabled, one slot, minimum 8 MiB. Payload cap is not process RSS. README reports loopback/LAN rolling, seek and idle reopen tests; not independently rerun in this session.

## Open gates
Native LG ARMv7 package, measured RSS, real 4K endurance, backward seek integrity, cleanup, flash-write audit and install/rollback remain unverified. Main contains packaging and CI files missing from this branch; do not merge blindly. No device deployment performed in this session.

Next: inspect current source and build environment, restore compatible packaging, run regressions and device acceptance tests. See ROADMAP.md and CONTINUE_PLAN.md.

## RAM audit
Factory rejects rolling budgets smaller than four torrent pieces. A 32 MiB cap therefore rejects pieces larger than 8 MiB. Preserve the hard cap; do not silently increase memory. PieceAware RAM is a proposed admission policy, not implemented.

## ElasticWindow experiment
Commits ea005c39 and ecb50bf3 expose and integrate sole-slot capacity for rolling window sizing. With 32 MiB cap, 8 MiB floor and 2 MiB pieces, calculated window increases from 4 to 16 MiB. Multi-slot floor unchanged. Compilation and runtime tests pending. Commit 6d855f06 improves admission diagnostics.

## CI validation
RAM validation run 51783246880, commit 11071aab: job success; locked library tests, idle reopen and variable bandwidth integration commands succeeded. Native LG and RSS acceptance remain pending.

## ARMv7 candidate validation
Commit 83c14f09: run 51784053036 built both GNU ARMv7 ABI variants and uploaded ELF/ABI reports and checksums. Soft ABI ZIP 6622325 bytes, hardfloat ZIP 6650382 bytes. RAM run 51784052966: 58 passed, zero failed, four ignored. Device ABI and RSS still unverified; no native IPK or deployment.

2026-12-25: static ARMv7 musl candidate run 51786409130 succeeded (Zig 0.14.1, Rust 1.88); ELF checks rejected dynamic dependencies, QEMU HTTP /health/live passed. Artifact 17849376407. Owner extracted binary on Windows: 11517024 bytes; SHA256SUMS comparison returned True. RAM regression run 51786408992 succeeded. Native webOS IPK and physical TV acceptance remain pending; 32 MiB payload budget is not total RSS.


### 2026-12-25 — physical LG diagnostic candidate
Static ARMv7 run 51799494827 built successfully. Physical LG/Lampa playback FAIL. With elastic cap 64 MiB, minimum 32 MiB, storage reserve 64 MiB, HTTP 409 explicitly reports `experimental rolling mode permits one active stream per torrent`. First session delivered 2359296 bytes, first byte 2413 ms; second delivered zero; both interrupted. Sampled peak RSS 34390016 bytes, not a sustained playback benchmark. Storage health allowed writes; stopped test directory 68 KiB with empty downloads before diagnostic run. Native IPK installation remains unverified. Next: coordinate concurrent range admission and retirement, test overlapping readers and byte integrity under bounded RAM before TV retest. Do not remove single-reader guard without proving retirement safety. Additional causes of player failure remain possible.
