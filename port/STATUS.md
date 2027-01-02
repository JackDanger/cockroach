<<<<<<< HEAD
# Port status (2027-01-02T00:17:53Z)

| subsystem | recon | design | model | strongest result |
|---|---|---|---|---|
| replication | ✅ | ✅ | redis_replication.dg |  |
| aof | ✅ | ✅ | redis_aof.dg |  |
| cluster_bus | ✅ | ✅ | redis_cluster_bus.dg |  |
| failover | ✅ | ✅ | redis_failover.dg |  |
| sentinel | ✅ | ✅ | redis_sentinel.dg |  |
| bio | ✅ | ✅ | redis_bio.dg |  |
| iothreads | ✅ | ✅ | redis_iothreads.dg |  |
| blocked | ✅ | ✅ | redis_blocked.dg |  |
| expireevict | ✅ | ✅ | redis_expireevict.dg |  |
| multiwatch | ✅ | ✅ | redis_multiwatch.dg |  |
| scripts | ✅ | ✅ | redis_scripts.dg |  |
| pubsubtrack | ✅ | ✅ | redis_pubsubtrack.dg |  |
| streamsgroup | ✅ | ✅ | redis_streamsgroup.dg |  |
| module_gil | ✅ | ✅ | redis_module_gil.dg |  |
| kvrehash | ✅ | ✅ | redis_kvrehash.dg |  |

fleet: 1 chains; load: 1.46 1.67 4.28
=======
# Port status (2026-12-31T22:37:21Z)

| subsystem | recon | design | model | strongest result |
|---|---|---|---|---|
| hlc | ✅ | ✅ | cockroach_hlc.dg | — |
| raft | ✅ | ✅ | cockroach_raft.dg | — |
| liveness | ✅ | ✅ | cockroach_liveness.dg | — |
| leases | ✅ | ✅ | cockroach_leases.dg | — |
| locktable | ✅ | ✅ | cockroach_locktable.dg | — |
| intents | ✅ | ✅ | cockroach_intents.dg | — |
| closedts | ✅ | ✅ | cockroach_closedts.dg | — |
| splitmerge | ✅ | ✅ | cockroach_splitmerge.dg | — |

fleet: 1 chains; load: 0.00 0.00 0.03
>>>>>>> 3b95a86 (batching overhaul: detached pilot launched, Rattle aarch64 fast mode restored (F1), wave-2 recon lanes, record lane)
