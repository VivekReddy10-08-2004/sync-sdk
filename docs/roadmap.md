# Next steps

Use the [implementation map](implementation/README.md) to pick up a change.
Check the [release record](sync-sdk-release-qualification.md) for published
support and the [issue tracker](https://github.com/VivekReddy10-08-2004/sync-sdk/issues)
for current priorities.

| Open work | Completion evidence |
| --- | --- |
| Qualify the peer preview | Measure connected TLS latency, the impaired backlog drain, and a 30–60 minute crash and reconnect soak. Audit exact event IDs and digests. Record the workload with the [qualification evidence](qualification-evidence.md). |
| Qualify the security candidate on hosted runners | Build and scan both images, verify the release attestations, and record the independent review. Link results from the exact candidate in [qualification evidence](qualification-evidence.md). |
| Measure central throughput after hardening | Run the same workload and durability settings on the baseline and candidate. Publish both results with the [benchmark evidence](benchmarks.md). |
