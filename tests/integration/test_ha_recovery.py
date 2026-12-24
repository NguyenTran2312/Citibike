"""INF-04 (issue #35): is any data lost or duplicated after a fault in the pipeline?

  gbfs-mock -> gbfs-poller -> Kafka -> spark-streaming -> Iceberg Bronze -> Silver
                                    -> latest-state-consumer -> PostgreSQL

Every scenario runs the real pipeline, stops the poller, waits until the rest has caught up
and asks problems(), which reads each system directly and never the counters of a job:

  AC1  every poll with raw data is complete (all stations in Kafka, raw in MinIO) or kept for
       --replay, and every message in the Kafka log is in Bronze, same position and content;
  AC2  no Kafka position twice in Bronze, no (station_id, poll_id) twice in Silver, Silver has
       exactly the keys that are in Kafka, PostgreSQL equals the latest Silver observations.

test_1 runs without a fault, test_2 and test_3 with a Kafka outage, test_4 to test_6 with a MinIO
or catalog outage, test_7 and test_8 with a crash of the Spark cluster under the running job,
test_10 with a kill of the whole stack, test_11 with the loss of the PostgreSQL volume.
test_9 damages the stored data on purpose and shows that problems() reports each damage; it sorts
last (test_10 and test_11 come first). Further fault scenarios are `self.scenario(fault=...)`; the
workflow selects the tests by name (.github/workflows/integration.yml, job ha-recovery).

  AC3  measured from outside the jobs, from the moment the fault command is issued (crash) or
       the start command is issued (outage): Kafka confirms a write of this test, PostgreSQL
       and Silver hold an observation collected since the broker restarted (so both times
       include the wait for the next poll, up to 60 s).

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
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition  # noqa: E402
from tests.integration.crash_helper import crash_process, inspect  # noqa: E402
from tests.integration.ha_oracle import differences  # noqa: E402
from tests.integration.test_poller_shutdown import (  # noqa: E402
    CONTROL, FEEDS, STATIONS, TOPICS, Polls, compose, exit_code)

TABLES = {"station_status": "gbfs_status", "station_information": "gbfs_station_information"}
RUN_SECONDS = int(os.getenv("HA_RUN_SECONDS", "240"))   # status is polled every 60 s
CATCHUP_SECONDS = int(os.getenv("HA_CATCHUP_SECONDS", "600"))
OUTAGE_SECONDS = 90     # longer than a poll interval, so at least one poll meets the outage
LIMITS = {"Kafka write": 60, "consumer": 240, "Spark": 600}   # AC3, seconds
PROBE_TOPIC = "ha.probe"
# Every service that keeps running, each before the ones it depends on.
STACK = ("gbfs-poller", "latest-state-consumer", "spark-streaming", "trino", "spark-worker",
         "spark-master", "iceberg-rest", "postgres", "kafka", "minio", "gbfs-mock")
# The one operator command after an outage (docs/ha-runbook.md), safe while the poller runs: a poll
# is in progress for less than 2 minutes, so raw.json older than 3 belongs to a kept one. Oldest
# first, one process each: a poll that cannot be replayed does not stop the ones after it.
REPLAY = """find /app/data/gbfs -name raw.json -mmin +3 -printf '%T@ %h\\n' | sort -n | cut -d' ' -f2 \\
  | xargs -r -n 1 python -m ingestion.gbfs.poller --replay"""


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


def container(service):
    return compose("ps", "-a", "-q", service).stdout.strip()


def kafka_accepts_a_write():
    acknowledged = []
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "acks": "all",
                         "broker.address.family": "v4", "message.timeout.ms": 2000, "log_level": 0})
    producer.produce(PROBE_TOPIC, b"probe", on_delivery=lambda error, _: acknowledged.append(not error))
    producer.flush(3)
    return acknowledged == [True]


def next_status_poll(timeout=90):
    """Return when the poller asks for the next station_status: it is about to use Kafka."""
    def requests():
        return (CONTROL / "requests.log").read_text().count("station_status")
    seen, deadline = requests(), time.monotonic() + timeout
    while requests() == seen:
        if time.monotonic() > deadline:
            raise TimeoutError(f"no station_status request in {timeout} s")
        time.sleep(0.05)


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
        compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092",
                "--create", "--if-not-exists", "--topic", PROBE_TOPIC)

    def wait_until(self, what, start, check):
        while not (done := check()) and time.time() - start <= LIMITS[what]:
            time.sleep(0.5)
        elapsed = time.time() - start
        print(f"    {what}: {elapsed:.1f} s (limit {LIMITS[what]} s)", flush=True)
        self.assertTrue(done and elapsed <= LIMITS[what], f"AC3: {what} not back in {LIMITS[what]} s")

    def assertFresh(self, what, start, collected_after=None):
        """An observation collected after `start` (or later) reaches the target of `what` in time."""
        moment = datetime.fromtimestamp(collected_after or start, timezone.utc)
        after = f"collected_at > {{}} '{moment:%Y-%m-%d %H:%M:%S.%f} UTC'"

        def in_postgres():
            try:
                return psql("SELECT count(*) FROM station_status_latest "
                            f"WHERE {after.format('timestamptz')}").strip() != "0"
            except subprocess.CalledProcessError:   # PostgreSQL is still starting
                return False

        def in_silver():
            try:
                return trino("SELECT count(*) FROM iceberg.silver.gbfs_status "
                             f"WHERE {after.format('timestamp')}") != [["0"]]
            except RuntimeError:   # no table before the first Spark start, or storage not back yet
                return False
        self.wait_until(what, start, {"consumer": in_postgres, "Spark": in_silver}[what])

    def assertFlowing(self, start, collected_after=None):
        self.assertFresh("consumer", start, collected_after)
        self.assertFresh("Spark", start, collected_after)

    def kept_polls(self, start, required=True):
        """The polls the outage left for --replay, once REPLAY takes them all."""
        time.sleep(max(0, start + 200 - time.time()))
        polls = Polls(self.since)
        kept = [f"/app/data/gbfs/{f}/{p}" for f in FEEDS for p in polls.polls[f] if polls.state(f, p) == "kept"]
        print(f"    kept: {kept}")
        self.assertTrue(kept or not required, "no poll met the outage: this run proves nothing")
        return kept

    def replay(self):
        run = compose("exec", "-T", "gbfs-poller", "sh", "-c", REPLAY, check=False)
        self.assertEqual(run.returncode, 0, run.stderr[-2000:])

    def storage_outage(self, service, down, seconds, up):
        """`service` is lost for `seconds`; meanwhile PostgreSQL still gets new observations.
        Returns once Spark works again without help, with the time the service was started."""
        next_status_poll()
        lost = time.time()
        compose(down, service)
        print(f"\n    {service}: {down}", flush=True)
        self.assertFresh("consumer", lost)
        time.sleep(max(0, lost + seconds - time.time()))
        self.assertNotEqual(inspect(container(service)).status, "running", f"{service} came back by itself")
        start = time.time()
        compose(up, service)
        print(f"    {service}: {up} after {start - lost:.0f} s", flush=True)
        self.assertFlowing(start)
        return start

    def spark_crash(self, service, process):
        """The daemon dies and Docker restarts it; Spark must get new data into Silver without help."""
        spark, start = container(service), time.time()
        crash_process(spark, process)
        while inspect(spark).status != "running":
            self.assertLess(time.time() - start, 30, f"Docker did not restart {service}")
            time.sleep(0.1)
        print(f"\n    {service} crashed and restarted", flush=True)
        self.assertFlowing(start)

    def scenario(self, fault=None):
        """Run the pipeline, call `fault()` while data flows (it must return with the dependency
        available again), stop the poller and wait until problems() finds nothing."""
        self.since = datetime.now(timezone.utc)
        compose("up", "-d", "gbfs-poller", "latest-state-consumer", "spark-streaming")
        if fault:
            print("\n    before the fault:")
            self.assertFlowing(self.since.timestamp())
            fault()
            for service in ("spark-streaming", "latest-state-consumer", "gbfs-poller"):
                print(f"    {service}: {inspect(container(service)).restart_count} restart(s)")
        else:
            time.sleep(RUN_SECONDS)
        compose("stop", "gbfs-poller")
        self.assertEqual(exit_code(), 0, "gbfs-poller did not stop cleanly")
        polls = Polls(self.since)
        print(f"\n    polls: { {feed: dict(count) for feed, count in polls.summary().items()} }", flush=True)
        self.assertEqual(polls.violations(), [])
        self.assertGreaterEqual(polls.summary()["station_status"]["complete"], 2)
        self.assertEqual({feed: count["kept"] for feed, count in polls.summary().items()},
                         dict.fromkeys(FEEDS, 0), "polls still wait for --replay")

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

    def test_2_kafka_crash(self):
        """The broker process dies while a poll is sent and Docker restarts it. The producer gives
        up after 30 s (message.timeout.ms); a slower restart leaves that poll for the replay."""
        def fault():
            kafka = container("kafka")
            before = inspect(kafka)
            next_status_poll()
            start = time.time()
            # Not SIGKILL (ignored by PID 1 from inside) nor `docker kill` (no automatic restart).
            compose("exec", "-T", "kafka", "sh", "-c", "kill -SEGV 1", check=False)
            while (after := inspect(kafka)).restart_count == before.restart_count or after.status != "running":
                self.assertLess(time.time() - start, 30, f"no crash and automatic restart: {before} {after}")
                time.sleep(0.1)
            restarted = time.time()
            print(f"\n    broker crashed: {before} -> {after}")
            self.wait_until("Kafka write", start, kafka_accepts_a_write)
            self.assertFlowing(start, collected_after=restarted)
            since = datetime.fromtimestamp(start, timezone.utc).isoformat()
            self.assertIn("citibike-gbfs-producer", compose("logs", "--since", since, "gbfs-poller").stdout,
                          "the poll was not being sent when the broker died: run again")
            if self.kept_polls(restarted, required=False):
                self.replay()
        self.scenario(fault)

    def test_3_kafka_down_for_90_seconds(self):
        """Polls of the outage are kept and one command replays them, with the poller running."""
        def fault():
            # While a poll is sent, without a clean shutdown. Docker does not restart a container
            # that was killed from outside.
            next_status_poll()
            compose("kill", "kafka")
            time.sleep(OUTAGE_SECONDS)
            self.assertEqual(inspect(container("kafka")).status, "exited", "Kafka came back by itself")
            start = time.time()
            compose("start", "kafka")
            self.wait_until("Kafka write", start, kafka_accepts_a_write)
            self.assertFlowing(start)
            kept = self.kept_polls(start)
            # A first replay that dies after Kafka confirmed a poll, before it noted that down:
            # the documented command then sends every message of the poll a second time.
            compose("exec", "-T", "-e", "GBFS_KEEP_LOCAL=true", "gbfs-poller", "sh", "-c", REPLAY)
            compose("exec", "-T", "gbfs-poller", "rm", *(f"{poll}/kafka_delivery.json" for poll in kept))
            self.replay()
            sent = [json.loads(value)["poll_id"] for feed in FEEDS for *_, value in kafka_messages(TOPICS[feed])]
            copies = sum(sent.count(poll.split("/")[-1]) for poll in kept)
            print(f"    messages of the kept polls in Kafka: {copies}")
            self.assertGreaterEqual(copies, 2 * STATIONS * len(kept), "no duplicate sent: AC2 is not tested")
        self.scenario(fault)

    def test_4_minio_down_for_90_seconds(self):
        """MinIO holds the tables, the checkpoints and the raw archive. Kafka has the messages, so
        only the archive needs the replay command."""
        def fault():
            start = self.storage_outage("minio", "kill", OUTAGE_SECONDS, "start")
            self.kept_polls(start)
            self.replay()
        self.scenario(fault)

    def test_5_minio_frozen_for_180_seconds(self):
        """MinIO accepts connections and never answers: requests hang instead of failing."""
        def fault():
            start = self.storage_outage("minio", "pause", 2 * OUTAGE_SECONDS, "unpause")
            self.kept_polls(start)
            self.replay()
        self.scenario(fault)

    def test_6_catalog_down_for_90_seconds(self):
        """Spark stops and Docker restarts it until the catalog is back; no poll needs the catalog.
        So nothing is left to do after the start."""
        self.scenario(lambda: self.storage_outage("iceberg-rest", "kill", OUTAGE_SECONDS, "start"))

    def test_7_spark_worker_crash(self):
        """The worker takes the executor of the running job with it."""
        self.scenario(lambda: self.spark_crash("spark-worker", "org.apache.spark.deploy.worker.Worker"))

    def test_8_spark_master_crash(self):
        """The restarted master must take the running job back from its recovery directory
        (SPARK_MASTER_OPTS in docker-compose.yml); otherwise the job waits for it forever."""
        self.scenario(lambda: self.spark_crash("spark-master", "org.apache.spark.deploy.master.Master"))

    def test_10_whole_stack_killed(self):
        """Every container dies at once, then all start without waiting for each other and in the
        wrong order: after a reboot Docker knows neither depends_on nor healthchecks."""
        def fault():
            running = set(compose("ps", "--services", "--status", "running").stdout.split())
            self.assertEqual(running, set(STACK), "STACK must name every service that keeps running")
            containers = [container(service) for service in STACK]
            next_status_poll()
            compose("kill")
            self.assertEqual(compose("ps", "-q", "--status", "running").stdout, "", "not everything was killed")
            start = time.time()
            subprocess.run(["docker", "start", *containers], check=True, capture_output=True)
            print("\n    stack killed and started")
            self.wait_until("Kafka write", start, kafka_accepts_a_write)
            self.assertFlowing(start)
            if self.kept_polls(start, required=False):
                self.replay()
        self.scenario(fault)

    def test_11_postgres_volume_lost(self):
        """The latest state is gone and the consumer's Kafka offsets are not: the next poll, which
        has every station, fills the new database."""
        def fault():
            next_status_poll()
            compose("rm", "--stop", "--force", "postgres")
            subprocess.run(["docker", "volume", "rm", f"{PROJECT}_postgres-data"], check=True, capture_output=True)
            start = time.time()
            compose("up", "-d", "postgres")
            print("\n    postgres-data removed, postgres created again")
            self.assertFlowing(start)
        self.scenario(fault)

    def test_9_damaged_data_is_reported(self):
        """Last: needs the data of the scenarios above, and nothing may write to it."""
        compose("stop", "gbfs-poller", "spark-streaming", "latest-state-consumer")
        self.assertEqual(problems(), [], "the data must be sound before it is damaged")
        bronze, silver = "iceberg.bronze.gbfs_status", "iceberg.silver.gbfs_status"
        # Sent once: a replayed poll is in Bronze several times, at different Kafka positions.
        station, poll = trino(f"SELECT station_id, poll_id FROM {bronze} WHERE dq_is_valid "
                              "GROUP BY station_id, poll_id HAVING count(*) = 1 LIMIT 1")[0]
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
