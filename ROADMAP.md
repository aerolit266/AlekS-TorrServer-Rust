# Roadmap

## Release readiness

- Run long-duration mixed playback tests with RSS, file descriptor and disk measurements.
- Verify reserve handling under real disk pressure and interruptions on disposable filesystems.
- Add an authenticated deployment option and audit the complete HTTP surface before public network deployment.
- Publish signed platform builds after Linux, Windows and ARM64 tests.

## Playback

- Measure startup time, stalls and seek latency on reproducible local swarms.
- Extend server read diagnostics with optional player-reported buffering.
- Extend subtitle conversion to more encodings and formats.
- Integrate and evaluate the proposed deadline scheduler against the backend baseline.
- Test subtitle formats, multiple audio tracks, playlists and device-specific playback.
- Investigate optional DLNA and external remuxing without imposing a transcoder on every installation.

## Resource management

- Design a bounded piece cache with explicit ownership of active reader ranges.
- Add per-session and filesystem budgets with safe reclamation and explicit retention policies.
- Test cancellation, restart, low space, failed peers and concurrent readers over long runs.

These are planned work. The current storage guard pauses downloads and never deletes user data.
