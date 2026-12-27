"""Reconcile versioned campaign exports after Kafka consumer restarts."""
import csv
import json
import os
import sqlite3
import time
import uuid
from contextlib import closing
from hashlib import sha256
from urllib.request import urlopen

URL = "https://raw.githubusercontent.com/SusanCloy/KAG_ConversionAnalysis/main/KAG_conversion_data.csv"
FIELDS = ("ad", "campaign", "version", "impressions", "clicks", "approvals")


def classify(impressions, clicks, approvals):
    if impressions < clicks or min(impressions, clicks, approvals) < 0:
        return "invalid"
    return "attribution_gap" if clicks == 0 and approvals > 0 else "ok"


def source(raw):
    events = []
    for row in csv.DictReader(raw.splitlines()):
        values = [int(row[k]) for k in ("Impressions", "Clicks", "Approved_Conversion")]
        events.append([row["ad_id"], row["xyz_campaign_id"], 1, *values])
    if not events or len(events) != len({e[0] for e in events}):
        raise ValueError("Expected one authoritative row per ad")
    return events


def open_state(path, topic):
    db = sqlite3.connect(path)
    db.executescript("""
    CREATE TABLE IF NOT EXISTS checkpoint(topic TEXT PRIMARY KEY, pos INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS ads(ad TEXT PRIMARY KEY, campaign TEXT, version INT,
        impressions INT, clicks INT, approvals INT);
    CREATE TABLE IF NOT EXISTS audit(offset INTEGER PRIMARY KEY, outcome TEXT, payload BLOB);
    """)
    with db:
        db.execute("INSERT OR IGNORE INTO checkpoint VALUES (?,0)", (topic,))
    if db.execute("SELECT count(*) FROM checkpoint").fetchone()[0] != 1:
        db.close()
        raise ValueError("Use a separate state file per topic")
    return db


def position(db):
    return db.execute("SELECT pos FROM checkpoint").fetchone()[0]


def apply(db, offset, payload):
    """Single writer, contiguous offsets, one dedicated non-compacted partition."""
    with db:
        if offset < position(db):
            return "redelivery"
        if offset != position(db):
            raise ValueError("Offset gap")
        try:
            e = json.loads(payload)
        except (ValueError, TypeError):
            e = None
        reason = "malformed"
        if (isinstance(e, list) and len(e) == 6
                and all(isinstance(k, str) and k.isascii() and k.isdecimal() for k in e[:2])
                and all(type(x) is int and 0 <= x <= 10**12 for x in e[2:]) and e[2]):
            prior = db.execute("SELECT * FROM ads WHERE ad=?", (e[0],)).fetchone()
            if classify(*e[3:]) == "invalid":
                reason = "invalid"
            elif prior and e[2] < prior[2]:
                reason = "stale"
            elif prior and e[2] == prior[2]:
                reason = "duplicate" if tuple(e) == prior else "conflict"
            else:
                reason = "corrected" if prior else "inserted"
                db.execute("INSERT OR REPLACE INTO ads VALUES (?,?,?,?,?,?)", e)
        db.execute("INSERT INTO audit VALUES (?,?,?)", (offset, reason, payload))
        db.execute("UPDATE checkpoint SET pos=?", (offset+1,))
    return reason


def scenario(rows):
    # The export is authoritative. Simulate an earlier undercount and its replacement.
    if not rows[0][3]:
        raise ValueError("First ad needs impressions for the correction fixture")
    early = rows[0].copy()
    early[3] += 100
    corrected = rows[0].copy()
    corrected[2] = 2
    conflict = corrected.copy()
    conflict[5] += 1
    invalid = [*rows[1][:2], 2, 1, 2, 0]
    return [json.dumps(e).encode() for e in
            [early, *rows[1:], *rows[1:26], corrected, early, conflict, invalid]] + [b"{broken"]


def reconcile(db, rows):
    expected = {r[0]: (r[1], *r[3:]) for r in rows}
    actual = {r[0]: (r[1], *r[3:]) for r in db.execute("SELECT * FROM ads")}
    if actual != expected:
        raise ValueError("Source mismatch. Withhold the new Redis snapshot")
    return dict(db.execute("SELECT outcome,count(*) FROM audit GROUP BY outcome"))


def drain(topic, path, stop, config):
    from confluent_kafka import Consumer, TopicPartition
    with closing(open_state(path, topic)) as db:
        consumer = Consumer({**config, "group.id": topic, "enable.auto.commit": False,
                             "auto.offset.reset": "error"})
        try:
            partition = TopicPartition(topic, 0)
            low, high = consumer.get_watermark_offsets(partition, timeout=20)
            if not low <= position(db) <= stop <= high:
                raise ValueError("Retention or incomplete delivery")
            consumer.assign([TopicPartition(topic, 0, position(db))])
            deadline = time.monotonic()+90
            while position(db) < stop:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Consumer stalled")
                msg = consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                apply(db, msg.offset(), msg.value())
        finally:
            consumer.close()
        return position(db)


def main():
    import redis
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from pyspark.sql import SparkSession
    raw = urlopen(URL, timeout=60).read()
    rows = source(raw.decode("utf-8-sig"))
    if len(rows) < 1000:
        raise ValueError("Truncated export")
    messages = scenario(rows)
    topic = "campaign-" + uuid.uuid4().hex
    path = os.path.join(os.getenv("STATE_DIR", "/tmp"), topic+".sqlite")
    config = {"bootstrap.servers": "broker:9092"}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=45)
    try:
        producer = Producer({**config, "enable.idempotence": True})
        errors = []
        def delivered(err, msg):
            if err:
                errors.append(str(err))
        for payload in messages:
            producer.produce(topic, value=payload, on_delivery=delivered)
            producer.poll(0)
        if producer.flush(45) or errors:
            raise RuntimeError("Producer delivery failed")
        cut = drain(topic, path, len(rows)//2, config)
        # Discard both connections and resume from durable state.
        end = drain(topic, path, len(messages), config)
        with closing(open_state(path, topic)) as db:
            counts = reconcile(db, rows)
            if counts != dict(inserted=len(rows), duplicate=25, corrected=1, stale=1,
                              conflict=1, invalid=1, malformed=1):
                raise RuntimeError(counts)
            records = list(db.execute("SELECT * FROM ads"))
        spark = (SparkSession.builder.master("local[2]").appName("ad-replay")
                 .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", 2)
                 .config("spark.sql.warehouse.dir", "/tmp/warehouse").getOrCreate())
        try:
            spark.createDataFrame(records, list(FIELDS)).createOrReplaceTempView("ads")
            stats = [r.asDict() for r in spark.sql("""
                SELECT campaign, count(*) AS ads, sum(clicks)/nullif(sum(impressions),0) AS ctr,
                       sum(CASE WHEN clicks=0 AND approvals>0 THEN 1 ELSE 0 END) AS flagged
                FROM ads GROUP BY campaign ORDER BY campaign""").collect()]
        finally:
            spark.stop()
        cache = redis.Redis(host="cache", socket_timeout=3)
        key = "features:v2:"+topic
        snapshot = dict(source_sha256=sha256(raw).hexdigest(), offset=end, campaigns=stats)
        if cache.exists(key):
            raise RuntimeError("Unexpected snapshot collision")
        cache.setex(key, 900, json.dumps(snapshot, allow_nan=False))
        if json.loads(cache.get(key)) != snapshot:
            raise RuntimeError("Snapshot mismatch")
        return dict(resumed_at=cut, messages=end, unique_ads=len(rows), outcomes=counts,
                    state=path, redis_key=key, **snapshot)
    finally:
        admin.delete_topics([topic])[topic].result(timeout=30)


if __name__ == "__main__":
    print(json.dumps(main(), indent=2))
