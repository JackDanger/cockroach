# Port state (pilot snapshot 2027-01-02T04:37:01Z)

| subsystem | model | strongest tier | review | audit |
|---|---|---|---|---|
| replication | redis_replication.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/replication.md |
| aof | redis_aof.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/aof.md |
| cluster_bus | redis_cluster_bus.dg | PROVE-BLOCKED | APPROVE-WITH-NITS | see docs/audit/cluster_bus.md |
| failover | redis_failover.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/failover.md |
| sentinel | redis_sentinel.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/sentinel.md |
| bio | redis_bio.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/bio.md |
| iothreads | redis_iothreads.dg | PROVE-COMPLETE | REQUEST-CHANGES | see docs/audit/iothreads.md |
| blocked | redis_blocked.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/blocked.md |
| expireevict | redis_expireevict.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/expireevict.md |
| multiwatch | redis_multiwatch.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/multiwatch.md |
| scripts | redis_scripts.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/scripts.md |
| pubsubtrack | redis_pubsubtrack.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/pubsubtrack.md |
| streamsgroup | redis_streamsgroup.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/streamsgroup.md |
| module_gil | redis_module_gil.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/module_gil.md |
| kvrehash | redis_kvrehash.dg | PROVE-COMPLETE | APPROVE-WITH-NITS | see docs/audit/kvrehash.md |

fleet: 2 chains; load: 8.60 6.86 5.19
