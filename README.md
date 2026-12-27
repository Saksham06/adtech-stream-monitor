# Can campaign totals survive a consumer restart?

A campaign analyst sees approvals on ads with zero recorded clicks. Before using those totals to allocate spend, check whether the pipeline counted a retry, ignored a correction or lost an update.

## Reproduce the incident

~~~sh
docker compose build
docker compose run --rm lab
docker compose down -v
~~~

[GitHub Actions](https://github.com/Saksham06/adtech-stream-monitor/actions) runs the same tests and experiment. The [public export](https://github.com/SusanCloy/KAG_ConversionAnalysis/blob/main/KAG_conversion_data.csv) contains **ad aggregates**. There are no user histories or event timestamps. The retry pattern, revisions and malformed records are controlled fixtures. The source checksum is recorded in the output.

1. Publish the export to a fresh Kafka partition with a first revision that overstates impressions by 100. Add 25 identical retries, the corrected revision, a late original, a conflicting revision, an impossible count and broken JSON.
2. Close the Kafka consumer and SQLite database halfway through. Reopen both and resume at the saved next offset. Each transaction stores the accepted ad, audit decision and offset together. A test aborts the offset update and checks that the ad write rolls back.
3. Compare every retained ad, campaign and count with the authoritative export. Withhold publication on any mismatch. Spark computes campaign CTR as total clicks divided by total impressions. Redis publishes all campaigns together under one run-specific key for 15 minutes.

## Investigation

For the 1,143-row export, expect 1,173 messages. One correction replaces the earlier count. The stale revision and 25 retries leave totals unchanged. The three rejected payloads stay in the audit table. **71 ads still have approvals without clicks.** Investigate attribution windows and reporting definitions before treating this as an error. The export alone cannot establish the cause.

To inspect rejects, keep the lab container after it exits by omitting --rm. Copy the SQLite file printed in the JSON using docker cp, then run this query in SQLite.

~~~sql
SELECT offset, outcome, CAST(payload AS TEXT)
FROM audit WHERE outcome IN ('conflict','invalid','malformed')
ORDER BY offset;
~~~

## Scope

This is a bounded integration test with one writer and one contiguous, non-compacted partition. SQLite owns the checkpoint. A fresh run creates a new topic and state file. The demo removes the topic after the run. Recovery across host loss, concurrent consumers and sustained throughput remain untested. Redis is a disposable serving layer.

[Implementation](run.py) · [Rollback, redelivery and validation tests](test_lab.py)
