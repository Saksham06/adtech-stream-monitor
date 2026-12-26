"""Replay a finite Kafka partition and publish a reproducible feature snapshot."""
import csv
import json
import time
from urllib.request import urlopen
from collections import defaultdict

URL = "https://raw.githubusercontent.com/SusanCloy/KAG_ConversionAnalysis/main/KAG_conversion_data.csv"


def classify(impressions, clicks, approvals):
    if clicks == 0 and approvals > 0:
        return "attribution_gap"
    if impressions < clicks or min(impressions, clicks, approvals) < 0:
        return "invalid"
    return "ok"


def replay():
    import redis
    from confluent_kafka import Producer, Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic
    from pyspark.sql import SparkSession
    import uuid
    raw = urlopen(URL, timeout=60).read().decode("utf-8-sig")
    events = []
    for row in csv.DictReader(raw.splitlines()):
        values = [int(row[k]) for k in ("Impressions", "Clicks", "Approved_Conversion")]
        events.append([row["ad_id"], row["xyz_campaign_id"], *values, classify(*values)])
    if len(events) != len({e[0] for e in events}) or len(events) < 1000:
        raise ValueError("Expected unique ad rows")
    config = {"bootstrap.servers": "broker:9092"}
    topic = "campaign-" + uuid.uuid4().hex
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=45)
    producer = Producer(dict(config, **{"enable.idempotence": True}))
    for event in events + events[:25]:
        producer.produce(topic, key=event[0], value=json.dumps(event))
        producer.poll(0)
    if producer.flush(40):
        raise TimeoutError("Unsent events")
    consumer = Consumer({**config, "group.id": topic, "enable.auto.commit": False})
    consumer.assign([TopicPartition(topic, 0, 0)])
    received = []
    deadline = time.monotonic()+45
    try:
        while len(received) < len(events)+25 and time.monotonic() < deadline:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            received.append(json.loads(msg.value()))
    finally:
        consumer.close()
        admin.delete_topics([topic])[topic].result(timeout=30)
    if len(received) != len(events)+25:
        raise ValueError("Incomplete replay")
    spark = (SparkSession.builder.master("local[2]").appName("ad-replay")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", 2)
             .config("spark.sql.warehouse.dir", "/tmp/warehouse").getOrCreate())
    try:
        df = spark.createDataFrame(received, ["ad", "campaign", "impressions", "clicks", "approvals", "quality"])
        df.dropDuplicates(["ad"]).createOrReplaceTempView("ads")
        stats = [r.asDict() for r in spark.sql("""
            SELECT campaign, count(*) AS ads, sum(clicks)/sum(impressions) AS ctr,
                   sum(CASE WHEN quality='attribution_gap' THEN 1 ELSE 0 END) AS flagged
            FROM ads GROUP BY campaign ORDER BY campaign""").collect()]
    finally:
        spark.stop()
    if sum(s["ads"] for s in stats) != len(events):
        raise ValueError("Deduplication mismatch")
    cache = redis.Redis(host="cache", socket_timeout=2)
    with cache.pipeline(transaction=True) as pipe:
        for s in stats:
            pipe.setex("features:v1:"+s["campaign"], 900, json.dumps(s))
        pipe.execute()
    stored = [json.loads(cache.get("features:v1:"+s["campaign"])) for s in stats]
    if stored != stats:
        raise RuntimeError("Snapshot mismatch")
    return dict(messages=len(received), unique_ads=len(events), campaigns=stored)


def main():
    return replay()


if __name__ == "__main__":
    print(json.dumps(main(), indent=2, allow_nan=False, default=str))
