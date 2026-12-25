# Release roadmap

- [ ] Audit rolling RAM ownership, eviction, re-fetch and cleanup.
- [ ] Run locked unit and integration tests; retain failures and measurements.
- [ ] Verify LG ARMv7 ABI and native executable; package server in IPK, not only launcher.
- [ ] Test 32/64/128 MiB payload budgets against RSS, startup, stalls and seek latency; profiles are hypotheses.
- [ ] Verify two-hour 4K playback, peer loss, idle reopen and backward seek with authorized test media.
- [ ] Verify no payload writes to flash, bounded memory and session cleanup.
- [ ] Restore compatible cross-platform CI and packaging without losing RAM changes.
- [ ] Verify installation, update, uninstall and rollback before release.

- [ ] Add piece-aware admission diagnostics and test piece sizes 2–32 MiB against explicit memory caps.

- [ ] Compile and validate ElasticWindow commits ea005c39 / ecb50bf3; test single-slot and multi-slot memory pressure, seek and cleanup.
