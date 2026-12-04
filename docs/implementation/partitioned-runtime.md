# partitioned-runtime: client and relay integration

**Branch:** `partitioned-runtime` · **Base:** `partitioned-storage`

Carries partition checkpoints through direct and HTTP transports, binds each
local SQLite database to one tenant, and refuses ambiguous pending work before
its first dispatch. Relays, event IDs, and Kafka keys are partition-aware.

Stack `scalability-verification` on this branch.
