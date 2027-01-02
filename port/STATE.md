<<<<<<< HEAD
# Port state (pilot snapshot 2027-01-02T04:20:23Z)

| subsystem | model | strongest tier | review | audit |
|---|---|---|---|---|
| replication | redis_replication.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/replication.md |
| aof | redis_aof.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/aof.md |
| cluster_bus | redis_cluster_bus.dg | PROVE-BLOCKED | REQUEST-CHANGES | see docs/audit/cluster_bus.md |
| failover | redis_failover.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/failover.md |
| sentinel | redis_sentinel.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/sentinel.md |
| bio | redis_bio.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/bio.md |
| iothreads | redis_iothreads.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/iothreads.md |
| blocked | redis_blocked.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/blocked.md |
| expireevict | redis_expireevict.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/expireevict.md |
| multiwatch | redis_multiwatch.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/multiwatch.md |
| scripts | redis_scripts.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/scripts.md |
| pubsubtrack | redis_pubsubtrack.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/pubsubtrack.md |
| streamsgroup | redis_streamsgroup.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/streamsgroup.md |
| module_gil | redis_module_gil.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/module_gil.md |
| kvrehash | redis_kvrehash.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/kvrehash.md |

fleet: 0 chains; load: 4.38 3.99 3.18
=======
# Port state (pilot snapshot 2027-01-02T04:24:20Z)

| subsystem | model | strongest tier | review | audit |
|---|---|---|---|---|
| hlc | cockroach_hlc.dg | PROVE-COMPLETE | — | — |
| raft | cockroach_raft.dg | — | — | — |
| liveness | cockroach_liveness.dg | PROVE-COMPLETE | — | — |
| leases | cockroach_leases.dg | PROVE-COMPLETE | — | — |
| locktable | cockroach_locktable.dg | — | — | — |
| intents | cockroach_intents.dg | PROVE-COMPLETE | — | — |
| closedts | cockroach_closedts.dg | — | — | — |
| splitmerge | cockroach_splitmerge.dg | PROVE-COMPLETE | — | — |

fleet: 6 chains; load: 0.63 0.15 0.04
>>>>>>> 3b95a86 (batching overhaul: detached pilot launched, Rattle aarch64 fast mode restored (F1), wave-2 recon lanes, record lane)
