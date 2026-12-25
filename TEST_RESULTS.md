# Test evidence

2026-12-25: source inventory completed through GitHub. No new build or functional test run in this session. README reports loopback/LAN rolling transfer, seek and reopen after 45 seconds; historical report, not independently verified here. Real 4K endurance, 68 MB RSS, native IPK and cleanup remain unverified.

ElasticWindow: source changes committed, regression tests authored but not executed. Calculated 4 to 16 MiB window is not a measured playback improvement.

2026-12-25: GitHub Actions run 51783246880 completed successfully. cargo test --locked --lib, ram_reopen_idle and ram_variable_bandwidth commands all reported success. Individual test counts and detailed logs not inspected. No physical LG test.

2026-12-25: run 51784052966 logs inspected: library 56 passed, 4 ignored, 0 failed (0.14 s); idle reopen 1 passed (57.22 s); variable bandwidth 1 passed (9.51 s). These are test durations, not playback latency. Run 51784053036 both ARMv7 release builds, ELF report generation and artifact uploads succeeded. No device acceptance.
