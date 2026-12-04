# partitioned-storage: independent tenant histories

**Branch:** `partitioned-storage` · **Base:** `tenant-isolation`

Adds the bounded tenant registry, per-partition clocks, tenant-scoped SQL and
MongoDB bindings, partition-aware change capture, and atomic epoch rotation.
The migration creates the new metadata tables but never converts an existing
single-partition history.

Stack `partitioned-runtime` on this branch.
