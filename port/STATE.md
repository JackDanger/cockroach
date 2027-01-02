# Port state (pilot snapshot 2027-01-02T08:41:21Z)

| subsystem | model | strongest tier | review | audit |
|---|---|---|---|---|
| replication | redis_replication.dg | PROVE-BLOCKED | APPROVE-WITH-NITS | — |
| aof | redis_aof.dg | — | REQUEST-CHANGES | — |
| cluster_bus | redis_cluster_bus.dg | PROVE-BLOCKED | APPROVE-WITH-NITS | — |
| failover | redis_failover.dg | PROVE-COMPLETE | REQUEST-CHANGES | — |
| sentinel | redis_sentinel.dg | — | APPROVE-WITH-NITS | — |
| bio | redis_bio.dg | — | APPROVE-WITH-NITS | — |
| iothreads | redis_iothreads.dg | — | REQUEST-CHANGES | — |
| blocked | redis_blocked.dg | — | APPROVE-WITH-NITS | — |
| expireevict | redis_expireevict.dg | — | APPROVE-WITH-NITS | — |
| multiwatch | redis_multiwatch.dg | — | APPROVE-WITH-NITS | — |
| scripts | redis_scripts.dg | — | APPROVE-WITH-NITS | — |
| pubsubtrack | redis_pubsubtrack.dg | — | APPROVE-WITH-NITS | — |
| streamsgroup | redis_streamsgroup.dg | — | APPROVE-WITH-NITS | — |
| module_gil | redis_module_gil.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | — |
| kvrehash | redis_kvrehash.dg | — | APPROVE-WITH-NITS | — |

fleet: 5 chains; load: 14.96 15.04 14.80
