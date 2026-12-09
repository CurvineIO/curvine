# Best-effort batch Load for read caches

Use batch Load to warm a Curvine read cache from immutable UFS files when the workload can tolerate some files staying cold. UFS holds the source data. On a mount that permits direct UFS reads, an uncached file can be read from UFS while its background fill is pending or after the fill fails. This still requires UFS to be available and readable. A workload that requires every file to be hot should check the manifest job before starting.

## Enabling batch Load

Upgrade the standalone Transfer endpoints that share the PostgreSQL store before enabling batch Load. Enable it on the submitting clients as well. New manifest replay requires a batch-aware endpoint. To stop admitting batches, disable the option and keep an upgraded Transfer instance available to drain accepted work.

```toml
[transfer]
enable_batch_load = true   # defaults to false
batch_size = 256           # maximum files per execution batch
client_batch_size = 32     # maximum cold-read hints per client batch
```

## What happens when a fill fails?

- **Cold read.** Auto-cache submits a background hint. A busy client can drop the hint, or the copy can exhaust its retries. The foreground UFS read can still succeed, and a later miss can trigger another fill.
- **Explicit prewarm.** A file list produces one queryable job. Successful files remain usable if another file fails. A finished job reports `Completed` when no file failed, `PartialSuccess` when failures coexist with loaded or skipped files, and `Failed` when every file failed. Inspect the task results to identify missing files before relying on full cache coverage.
- **Cancellation.** A copy continues while another active job needs it. When the last consumer cancels, Transfer retries Worker cancellation until a terminal report or lease expiry. After expiry a partitioned Worker or delayed submission may still publish the old copy. Confirm the old Worker has stopped, or choose a distinct target, before reusing the path for different content or copy options.
