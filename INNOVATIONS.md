# Engineering innovations

Existing source modules: rolling RAM storage, Elastic Budget, Fair Admission, SmartBuffer, Planner Hook. PieceLease experiments exist. These are implementation facts, not claims of global novelty.

AdaptiveRAM hypothesis: adjust payload budget using bitrate, download rate, buffer horizon and available memory. Compare fixed 32/64/128 MiB budgets before implementing dynamic control. Metrics: startup, stalls, seek latency, RSS and byte integrity. Reject if adaptation increases stalls or violates memory bounds. Not implemented or tested.

PieceAware RAM: calculate the minimum viable budget from metadata before admission. Existing four-piece invariant remains until tests justify reducing it. Reject incompatible torrents explicitly rather than silently exceeding the configured cap. Hypothesis only.
