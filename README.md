# Ad traffic · is the campaign dashboard counting twice?

A campaign owner sees approvals without recorded clicks. Before optimizing spend, the data team needs to distinguish duplicate ingestion from an attribution gap.

[Public advertising export](https://github.com/SusanCloy/KAG_ConversionAnalysis/blob/main/KAG_conversion_data.csv) → Kafka partition → Python consumer → PySpark deduplication and weighted CTR → Redis snapshot.

The benchmark appends 25 deliberate duplicates. It verifies every published message arrives, checks unique IDs against source rows, then reads every cached feature back. A flag requests an attribution investigation. It is not a fraud verdict.

## Trade-offs

One record represents an ad aggregate, not a user event. The replay uses real Kafka transport followed by a bounded Spark batch. No production throughput or exactly-once guarantee is claimed. In a continuous service, use stable source IDs, checkpoint offsets with the sink, expire late data by event time and watch consumer lag. A single Redis transaction gives readers a coherent 15-minute snapshot in this demo.

## Reproduce

From this repository, run the same container check as [GitHub Actions](https://github.com/Saksham06/adtech-stream-monitor/actions). Docker Compose downloads dependencies on first use.

~~~sh
docker compose up --build --abort-on-container-exit --exit-code-from lab
docker compose down -v
~~~

The lab runs [tests](test_lab.py) before the [experiment](run.py). The final JSON in the log records the result. Removing volumes clears only the disposable Compose project state.
