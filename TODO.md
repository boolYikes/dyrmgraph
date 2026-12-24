### In Progress
- [ ] Docker build workflow for ingestion applications

### Backlog
- [ ] compress the csv before storing
- [ ] computed key uniqueness test? 
- [ ] must reject nulls in regex validation e.g., for gkg_id
- [ ] the event network table can just store the location computed key for the geo code
- [ ] Semantic rows and embeddings, the network tables
- [ ] Event*Code are based on CAMEO codes (zero-lead, unspecified digits). make change to schema and tests accordingly
- [ ] Use a singleton logger via a config object
- [ ] XCOM cleaner
- [ ] use Iceberg because merging lookup is a pain
- [ ] Compaction job (Continue with QueryExecutor.getPendingCompactionJobs)
- [ ] Backfill, historical

### Done
- [x] k8s migration
- [x] Messy env variables
- [x] on failure callback on a failure operator is awkward semantically. attach callbacks to actual tasks
- [x] Logging, metrics aggregation
- [x] clear ingestion bucket and do thorough integration test
- [x] fix validation errors
- [x] impl airflow handler tests
- [x] impl tf tests
- [x] impl unit tests