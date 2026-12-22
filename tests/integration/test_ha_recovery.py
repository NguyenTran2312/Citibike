"""INF-04 (issue #35): is any data lost or duplicated after a fault in the pipeline?

  gbfs-mock -> gbfs-poller -> Kafka -> spark-streaming -> Iceberg Bronze -> Silver
                                    -> latest-state-consumer -> PostgreSQL

Every scenario runs the real pipeline, stops the poller, waits until the rest has caught up
and asks problems(), which reads each system directly and never the counters of a job:

  AC1  every poll with raw data is complete (all stations in Kafka, raw in MinIO) or kept for
       --replay, and every message in the Kafka log is in Bronze, same position and content;
  AC2  no Kafka position twice in Bronze, no (station_id, poll_id) twice in Silver, Silver has
       exactly the keys that are in Kafka, PostgreSQL equals the latest Silver observations.

test_1 runs without a fault. test_9 damages the stored data on purpose and shows that
problems() reports each damage. HA-02: add the fault scenarios between them as
`self.scenario(fault=...)`.

It only runs on a Compose project of its own, named *-itest, next to the dev stack if memory
allows (about 7 GB). From the repository root, with infra/python/requirements.txt installed:

    export COMPOSE_PROJECT_NAME=citibike-ha-itest
    python -m unittest tests.integration.test_ha_recovery -v
    HA_KEEP=1 ...    # keep the stack for a look; the command that removes it is printed
"""
import json
import os
import subprocess
import tempfile
import time
import unittest
from datetime import datetime, timezone
from hashlib import md5

PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "")
if not PROJECT.endswith("-itest"):
    raise SystemExit("refusing to run: set COMPOSE_PROJECT_NAME=<name>-itest (this test stops "
                     "services, damages data and removes the project's volumes)")
os.environ["COMPOSE_FILE"] = ":".join([
    "docker-compose.yml", "tests/integration/poller-shutdown.compose.yml",
    "tests/integration/ha.compose.yml"])
for name, value in {"KAFKA_PORT": "59092", "MINIO_API_PORT": "59000", "MINIO_CONSOLE_PORT": "59001",
                    "GBFS_MOCK_CONTROL_DIR": tempfile.mkdtemp(prefix="ha-mock-")}.items():
    os.environ.setdefault(name, value)
os.environ["KAFKA_BOOTSTRAP_SERVERS"] = f"127.0.0.1:{os.environ['KAFKA_PORT']}"

# These read the settings above when they are imported.
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition  # noqa: E402
from tests.integration.ha_oracle import differences  # noqa: E402
from tests.integration.test_poller_shutdown import FEEDS, TOPICS, Polls, compose, exit_code  # noqa: E402

TABLES = {"station_status": "gbfs_status", "station_information": "gbfs_station_information"}
RUN_SECONDS = int(os.getenv("HA_RUN_SECONDS", "240"))   # status is polled every 60 s
CATCHUP_SECONDS = int(os.getenv("HA_CATCHUP_SECONDS", "600"))


def trino(sql):
    run = compose("exec", "-T", "trino", "trino", "--output-format", "TSV", "--execute", sql, check=False)
    if run.returncode != 0:
        raise RuntimeError(f"Trino: {run.stderr[-500:]}\n{sql}")
    return [line.split("\t") for line in run.stdout.splitlines()]


def psql(sql):
    return compose("exec", "-T", "postgres", "sh", "-c",
                   'psql -U "$POSTGRES_USER" -d citibike -v ON_ERROR_STOP=1 -XAtc "$1"', "sh", sql).stdout


def kafka_messages(topic, attempts=5):
    """Every message of the topic's log: (partition, offset, timestamp ms, value)."""
    for left in reversed(range(attempts)):
        try:
            return read_log(topic)
        except KafkaException as error:   # the client's connection, not the data: read again
            if not left or error.args[0].code() not in (KafkaError._TRANSPORT, KafkaError._DESTROY_BROKER):
                raise
            time.sleep(1)


def read_log(topic):
    # v4: the broker advertises localhost, which may be ::1, and Compose publishes on 127.0.0.1.
    reader = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                       "broker.address.family": "v4", "group.id": "ha-oracle", "enable.auto.commit": False})
    messages = []
    try:
        for partition in reader.list_topics(topic, timeout=30).topics[topic].partitions:
            first, end = reader.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
            reader.assign([TopicPartition(topic, partition, first)])
            position = first
            while position < end:
                message = reader.poll(30)
                if message is None or message.error():
                    raise RuntimeError(f"{topic}[{partition}] unreadable at {position} of {end}: "
                                       f"{message and message.error()}")
                position = message.offset() + 1
                messages.append((partition, message.offset(), message.timestamp()[1], message.value()))
    finally:
        reader.close()
    return messages


def bronze_problems(feed, messages):
    table = f"bronze.{TABLES[feed]}"
    rows = trino("SELECT kafka_partition, kafka_offset, CAST(round(to_unixtime(kafka_timestamp) * 1000) AS bigint), "
                 f"lower(to_hex(md5(to_utf8(raw_value)))) FROM iceberg.{table} WHERE kafka_topic = '{TOPICS[feed]}'")
    return differences(
        table, [(p, o, ts, md5(value).hexdigest()) for p, o, ts, value in messages],
        [(int(p), int(o), int(ts), digest) for p, o, ts, digest in rows], key=2)


def silver_problems(feed, messages):
    table = f"silver.{TABLES[feed]}"
    values = [json.loads(value) for *_, value in messages]
    return differences(table, [(v["station_id"], v["poll_id"]) for v in values],
                       [tuple(row) for row in trino(f"SELECT station_id, poll_id FROM iceberg.{table}")], key=2)


def postgres_problems():
    with tempfile.TemporaryDirectory() as out:
        run = subprocess.run(["bash", "tests/integration/latest_state_reconcile.sh", out],
                             capture_output=True, text=True)
    return [] if run.returncode == 0 else [f"PostgreSQL: {(run.stdout + run.stderr)[:600]}"]


def problems():
    found = []
    for feed in FEEDS:
        messages = kafka_messages(TOPICS[feed])
        found += bronze_problems(feed, messages) + silver_problems(feed, messages)
    return found + postgres_problems()


class HaRecoveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not os.getenv("HA_KEEP"):
            cls.addClassCleanup(compose, "down", "-v", check=False)
        else:
            print(f"\n    remove it with: docker compose -p {PROJECT} down -v")
        up = compose("up", "-d", "--build", "--wait", "kafka", "minio", "postgres", "trino", "spark-worker",
                     check=False)
        if up.returncode != 0:
            raise RuntimeError(f"docker compose up failed:\n{up.stderr[-2000:]}")

    def scenario(self, fault=None):
        """Run the pipeline, with `fault()` called half-way (it must return with the dependency
        available again), stop the poller and wait until problems() finds nothing."""
        since = datetime.now(timezone.utc)
        compose("up", "-d", "gbfs-poller", "latest-state-consumer", "spark-streaming")
        time.sleep(RUN_SECONDS / 2)
        if fault:
            fault()
        time.sleep(RUN_SECONDS / 2)
        compose("stop", "gbfs-poller")
        self.assertEqual(exit_code(), 0, "gbfs-poller did not stop cleanly")
        polls = Polls(since)
        print(f"\n    polls: { {feed: dict(count) for feed, count in polls.summary().items()} }", flush=True)
        self.assertEqual(polls.violations(), [])
        self.assertGreaterEqual(polls.summary()["station_status"]["complete"], 2)

        deadline = time.monotonic() + CATCHUP_SECONDS
        while True:
            try:
                found = problems()
            except RuntimeError as error:   # e.g. Bronze is created by the first Spark start
                found = [str(error)]
            if not found or time.monotonic() > deadline:
                break
            time.sleep(15)
        self.assertEqual(found, [], f"not caught up after {CATCHUP_SECONDS} s")
        # Nothing writes any more: a late replay of a batch can no longer hide.
        compose("stop", "spark-streaming", "latest-state-consumer")
        self.assertEqual(problems(), [])

    def test_1_no_fault(self):
        self.scenario()

    def test_9_damaged_data_is_reported(self):
        """Last: needs the data of the scenarios above, and nothing may write to it."""
        compose("stop", "gbfs-poller", "spark-streaming", "latest-state-consumer")
        self.assertEqual(problems(), [], "the data must be sound before it is damaged")
        station, poll = trino("SELECT station_id, poll_id FROM iceberg.silver.gbfs_status LIMIT 1")[0]
        bronze, silver = "iceberg.bronze.gbfs_status", "iceberg.silver.gbfs_status"
        row = f"station_id = '{station}' AND poll_id = '{poll}'"
        for table, sql, expected in (
                (bronze, f"DELETE FROM {bronze} WHERE {row}", {"bronze.gbfs_status: 1 missing"}),
                (bronze, f"INSERT INTO {bronze} SELECT * FROM {bronze} WHERE {row}",
                 {"bronze.gbfs_status: 1 duplicated"}),
                (silver, f"INSERT INTO {silver} SELECT * FROM {silver} WHERE {row}",
                 {"silver.gbfs_status: 1 duplicated"})):
            with self.subTest(sql.split(" WHERE")[0]):
                schema, name = table.split(".")[1:]
                [[snapshot]] = trino(f"""SELECT snapshot_id FROM iceberg.{schema}."{name}$refs" WHERE name = 'main'""")
                trino(sql)
                try:
                    self.assertReported(expected)
                finally:
                    trino(f"ALTER TABLE {table} EXECUTE rollback_to_snapshot({snapshot})")
        with self.subTest("PostgreSQL"):
            change = f"UPDATE station_status_latest SET num_bikes_available = num_bikes_available %s 1 " \
                     f"WHERE station_id = '{station}'"
            self.assertIn("UPDATE 1", psql(change % "+"))
            try:
                self.assertReported({f"PostgreSQL: [FAIL] station {station}"})
            finally:
                psql(change % "-")
        self.assertEqual(problems(), [], "the damage was not undone")

    def assertReported(self, expected):
        found = problems()
        print(f"\n    reported: {found}", flush=True)
        self.assertEqual(len(found), len(expected), found)
        for text in expected:
            self.assertTrue(any(problem.startswith(text) for problem in found), found)


if __name__ == "__main__":
    unittest.main()
