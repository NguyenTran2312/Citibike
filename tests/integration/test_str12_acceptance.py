"""STR-12 acceptance beyond the retained seven recovery scenarios.

Real four-query SIGKILL/restart with events during downtime, persistent query IDs,
actual Spark offset files and full business-content reconciliation for both feeds.
Also SIGKILL the Python driver immediately after each sink's synchronous commit.
Only new, suffixed resources in a dedicated *-itest Compose project are permitted.
Run with: python -m unittest tests.integration.test_str12_acceptance -v
"""
import copy
import json
import os
import re
import subprocess
import time
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from tests.integration import test_spark_recovery as existing
from tests.integration.str12_oracle import canonical, reconcile, reconcile_bronze
from tests.integration.str12_replay import assert_replay_completed, pending_boundary

JOBS = "/opt/project/streaming/jobs"
FAULT = "/opt/project/tests/integration/str12_fault_driver.py"
QUERY_SUFFIXES = {"gbfs_status_bronze": "status", "gbfs_information_bronze": "information",
                  "gbfs_status_silver": "silver_status", "gbfs_information_silver": "silver_information"}


class StreamingAcceptanceTest(unittest.TestCase):
    def setUp(self):
        if not existing.PROJECT.endswith("-itest"):
            raise RuntimeError("STR-12 acceptance requires an isolated COMPOSE_PROJECT_NAME ending -itest")
        # Inspect ownership before any mutation, including fault injection.
        ownership = {}
        for service in ("kafka", "minio", "iceberg-rest", "spark-master"):
            container = existing.compose("ps", "-q", service).stdout.strip()
            self.assertTrue(container, f"missing isolated service {service}")
            info = json.loads(subprocess.check_output(["docker", "inspect", container], text=True))[0]
            self.assertEqual(info["Config"]["Labels"]["com.docker.compose.project"], existing.PROJECT)
            volumes = [m["Name"] for m in info["Mounts"] if m["Type"] == "volume"]
            for volume in volumes:
                if volume.startswith(existing.PROJECT + "_"):
                    continue
                # Kafka's image declares additional anonymous volumes. Prove
                # exclusive ownership rather than mistaking these for shared data.
                self.assertRegex(volume, r"^[0-9a-f]{64}$", f"external volume on {service}")
                users = subprocess.check_output(
                    ["docker", "ps", "-aq", "--no-trunc", "--filter", f"volume={volume}"], text=True).split()
                self.assertEqual(users, [container], f"anonymous volume shared outside {service}")
            ownership[service] = {"container": container, "volumes": volumes}
        self.run = uuid.uuid4().hex[:12]
        self.root = f"s3a://checkpoints/str12-acceptance-{self.run}"
        self.directory = Path(os.environ.get("STR12_EVIDENCE_DIR", str(existing.LOG_DIR))) / self.run
        self.directory.mkdir(parents=True, exist_ok=False)
        self.save("ownership", {"project": existing.PROJECT, "services": ownership})
        self.topics = {f: f"gbfs.{f}.str12test.{self.run}" for f in ("status", "information")}
        self.tables = {f: {layer: f"lakehouse.{layer}.gbfs_{f}_str12test_{self.run}"
                           for layer in ("bronze", "silver")} for f in self.topics}
        self.env = {"GBFS_STATUS_TOPIC": self.topics["status"],
                    "GBFS_INFORMATION_TOPIC": self.topics["information"],
                    "BRONZE_STATUS_TABLE": self.tables["status"]["bronze"],
                    "BRONZE_INFORMATION_TABLE": self.tables["information"]["bronze"],
                    "SILVER_STATUS_TABLE": self.tables["status"]["silver"],
                    "SILVER_INFORMATION_TABLE": self.tables["information"]["silver"],
                    "STREAM_TRIGGER_INTERVAL": "2 seconds", "MAX_OFFSETS_PER_TRIGGER": "100000"}
        self.events = {f: [] for f in self.topics}
        self.processes = []
        self.producer = Producer({"bootstrap.servers": existing.KAFKA, "enable.idempotence": True,
                                  "acks": "all", "broker.address.family": "v4"})
        admin = AdminClient({"bootstrap.servers": existing.KAFKA, "broker.address.family": "v4"})
        for future in admin.create_topics([NewTopic(t, 3, 1, config={"retention.ms": "604800000",
                                                                   "cleanup.policy": "delete"})
                                           for t in self.topics.values()]).values():
            future.result(timeout=30)
        self.save("identity", {"run": self.run, "topics": self.topics, "tables": self.tables,
                               "checkpoint_root": self.root, "fixture_time": "2026-11-20T12:00:00Z"})

    def tearDown(self):
        # Preserve topics, tables, checkpoints and logs for inspection. Never delete volumes.
        if not hasattr(self, "processes"):
            return
        for process, output, name in self.processes:
            if process.poll() is None:
                self.kill(process, output, name + "-cleanup")

    def save(self, name, value):
        (self.directory / f"{name}.json").write_text(json.dumps(value, indent=2, sort_keys=True), encoding="utf-8")
        return value

    def fixture(self, feed, station=0, poll="initial", minutes=0):
        at = datetime(2026, 11, 20, 12, tzinfo=timezone.utc) + timedelta(minutes=minutes)
        message = {"station_id": f"station-{station:03d}", "poll_id": poll,
                   "collected_at": at.isoformat().replace("+00:00", "Z"),
                   "last_updated": int(at.timestamp())}
        if feed == "status":
            message.update(schema_version=1, num_bikes_available=station % 9,
                           num_docks_available=10 + station, last_reported=int(at.timestamp()) - 30,
                           is_installed=True, is_renting=station % 2 == 0, is_returning=True,
                           vehicle_types_available=[{"vehicle_type_id": "classic", "count": station % 9}])
        else:
            message.update(name=f"Station {station} / {poll}", lat=40.0 + station / 1000,
                           lon=-73.0 - station / 1000, short_name=None if station % 2 else str(station),
                           capacity=10 + station, region_id="71", is_virtual_station=False,
                           is_charging=station % 2 == 0,
                           rental_uris={"android": None, "ios": "citibike://station", "web": "https://fixture.invalid/"})
        return message

    def produce(self, feed, message, *, valid=True, partition=0, expected_error_type=None, diagnostic_fields=()):
        raw = message if isinstance(message, str) else json.dumps(message, sort_keys=True)
        key = message["station_id"] if isinstance(message, dict) else "invalid"
        timestamp = int(time.time() * 1000)  # current Kafka CreateTime; business fixture clocks stay fixed

        def delivered(error, msg):
            if error:
                raise RuntimeError(str(error))
            self.events[feed].append({"topic": msg.topic(), "partition": msg.partition(),
                                      "offset": msg.offset(), "timestamp_ms": timestamp,
                                      "key": key, "raw": raw, "valid": valid,
                                      "expected_error_type": expected_error_type,
                                      "diagnostic_fields": list(diagnostic_fields)})
        self.producer.produce(self.topics[feed], key=key, value=raw, timestamp=timestamp,
                              partition=partition, on_delivery=delivered)
        self.producer.poll(0)

    def flush(self):
        self.assertEqual(self.producer.flush(30), 0)
        self.save("produced", self.events)

    def offsets(self):
        result = {}
        consumer = Consumer({"bootstrap.servers": existing.KAFKA,
                             "group.id": f"str12-inspect-{self.run}", "enable.auto.commit": False,
                             "broker.address.family": "v4"})
        try:
            for feed, topic in self.topics.items():
                result[feed] = {str(p): list(consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10))
                                for p in range(3)}
        finally:
            consumer.close()
        return result

    def capture(self, name, feeds=("status", "information")):
        request = {"tables": [t for f in feeds for t in self.tables[f].values()],
                   "checkpoints": [f"{self.root}/{suffix}" for suffix in QUERY_SUFFIXES.values()]}
        result = existing.helper("capture", json.dumps(request))
        result["kafka_watermarks"] = self.offsets()
        return self.save(name, result)

    def assert_content(self, name, captured, feeds=("status", "information")):
        result = {}
        for feed in feeds:
            tables = captured["tables"]
            result[feed] = reconcile(self.events[feed], tables[self.tables[feed]["bronze"]]["rows"],
                                      tables[self.tables[feed]["silver"]]["rows"], feed)
            for p, (low, high) in captured["kafka_watermarks"][feed].items():
                self.assertEqual(low, 0, "fixture offsets expired unexpectedly")
                delivered = sorted(e["offset"] for e in self.events[feed] if str(e["partition"]) == p)
                self.assertEqual(delivered, list(range(low, high)), "unexplained Kafka offset gap")
        self.save(name, result)

    def start(self, name):
        cmd = existing.spark_cmd(f"{JOBS}/gbfs_history.py", "--checkpoint-dir", self.root, env=self.env)
        index = cmd.index("/opt/spark/bin/spark-submit") + 1
        cmd[index:index] = ["--master", "local[2]", "--conf", "spark.sql.shuffle.partitions=2"]
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        output = existing.Output(process)
        self.processes.append((process, output, name))
        return process, output

    def wait_four(self, output, timeout=360):
        seen = set()

        def progress(line):
            match = re.search(r"\[progress\] (\w+) .*input_rows=(\d+)", line)
            if match and int(match[2]) > 0:
                seen.add(match[1])
            return seen == set(QUERY_SUFFIXES)
        self.assertTrue(output.until(progress, timeout), f"four committed query boundaries missing: {seen}")

    def kill(self, process, output, name):
        marker = self.root
        code = ("import os,signal,json\n"
                "targets=[]\n"
                "for p in filter(str.isdigit,os.listdir('/proc')):\n"
                " try:\n"
                "  cmd=open('/proc/'+p+'/cmdline','rb').read()\n"
                f"  if int(p)!=os.getpid() and {marker.encode()!r} in cmd:\n"
                "   os.kill(int(p),signal.SIGKILL); targets.append(int(p))\n"
                " except ProcessLookupError: pass\n"
                "print(json.dumps(targets),flush=True)\n")
        killed = existing.compose("exec", "-T", "spark-master", "python3", "-c", code).stdout
        self.assertTrue(json.loads(killed), "no matching isolated Spark driver was killed")
        output.until(lambda line: False, 90)
        self.assertNotEqual(process.wait(timeout=90), 0)
        self.save(name, {"signal": "SIGKILL", "targets": json.loads(killed), "exit": process.returncode})
        (self.directory / f"{name}.txt").write_text(output.text(), encoding="utf-8")

    def job(self, feed, layer, fault=False):
        module = "gbfs_history" if layer == "bronze" else f"silver_{feed}"
        args = (["--sink", "bronze", "--feed", feed] if layer == "bronze" else [])
        args += ["--available-now", "--checkpoint-dir", self.root]
        env = dict(self.env)
        if fault:
            env["STR12_CRASH_TABLE"] = self.tables[feed][layer]
            return (FAULT, f"streaming.jobs.{module}", *args), env
        return (f"{JOBS}/{module}.py", *args), env

    def test_four_query_sigkill_reuses_checkpoints_and_processes_downtime(self):
        for feed in self.topics:
            for station in range(100):
                self.produce(feed, self.fixture(feed, station), partition=station % 3)
        self.flush()
        process, output = self.start("before-crash")
        self.wait_four(output)
        before = self.capture("before-crash")
        self.assert_content("before-reconciliation", before)
        self.kill(process, output, "crash")
        for feed in self.topics:
            original = self.fixture(feed)
            self.produce(feed, original)  # same business key, new Kafka occurrence
            self.produce(feed, self.fixture(feed, poll="newer", minutes=10))
            self.produce(feed, self.fixture(feed, poll="older", minutes=-10))
            changed = copy.deepcopy(original)
            changed["num_bikes_available" if feed == "status" else "name"] = 88 if feed == "status" else "replay changed"
            self.produce(feed, changed)  # committed observation must be preserved
            unchanged = copy.deepcopy(original)
            unchanged["poll_id"] = "same-values-different-poll"
            self.produce(feed, unchanged)
            invalid = self.fixture(feed, 999, poll="rejected")
            invalid["num_bikes_available" if feed == "status" else "lat"] = -1 if feed == "status" else 95
            self.produce(feed, invalid, valid=False, partition=1, expected_error_type="VALIDATION_ERROR",
                         diagnostic_fields=("num_bikes_available" if feed == "status" else "lat",))
            self.produce(feed, "{not-json", valid=False, partition=2, expected_error_type="PARSE_ERROR")
        self.flush()
        self.save("during-downtime-offsets", self.offsets())
        restarted, after_output = self.start("after-restart")
        self.wait_four(after_output)
        after = self.capture("after-recovery")
        self.assert_content("after-reconciliation", after)
        ids = []
        for path, old in before["checkpoints"].items():
            new = after["checkpoints"][path]
            self.assertIsNotNone(old["metadata"])
            self.assertEqual(new["metadata"], old["metadata"], "restart created a new query checkpoint")
            ids.append(json.loads(new["metadata"])["id"])
            self.assertGreater(new["commits"][-1], old["commits"][-1])
            self.assertEqual(new["offsets"][-1], new["commits"][-1])
            suffix = path.rsplit("/", 1)[1]
            if suffix in self.topics:
                source = json.loads(new["last_offsets"].splitlines()[-1])[self.topics[suffix]]
                self.assertEqual({str(p): v for p, v in source.items()},
                                 {p: values[1] for p, values in after["kafka_watermarks"][suffix].items()})
        self.assertEqual(len(set(ids)), 4, "query checkpoint identities interfered")
        self.kill(restarted, after_output, "completed-recovery-stop")

    def test_actual_crash_after_commit_before_checkpoint_for_each_sink(self):
        for feed in self.topics:
            for station in range(3):
                self.produce(feed, self.fixture(feed, station), partition=station)
        self.flush()
        for feed in self.topics:
            for layer in ("bronze", "silver"):
                job, env = self.job(feed, layer, fault=True)
                code, out, _ = existing.spark(f"actual-after-commit-{feed}-{layer}", *job, env=env)
                self.assertNotEqual(code, 0)
                self.assertIn("STR12_AFTER_COMMIT " + self.tables[feed][layer], out)
                suffix = feed if layer == "bronze" else f"silver_{feed}"
                path = f"{self.root}/{suffix}"
                before = self.capture(f"{feed}-{layer}-committed-before-restart", feeds=(feed,))
                checkpoint = before["checkpoints"][path]
                boundary = pending_boundary(checkpoint)
                self.save(f"{feed}-{layer}-uncommitted", {"exit": code, "checkpoint": checkpoint,
                                                        "boundary": boundary})
                self.assertEqual(len(before["tables"][self.tables[feed][layer]]["rows"]), 3)
                if layer == "bronze":
                    expected = {self.topics[feed]: {str(e["partition"]): e["offset"] + 1 for e in self.events[feed]}}
                    self.assertEqual(boundary["source_boundary"], [expected])
                    reconcile_bronze(self.events[feed], before["tables"][self.tables[feed]["bronze"]]["rows"], feed)
                else:
                    source = boundary["source_boundary"]
                    self.assertEqual(len(source), 1)
                    self.assertEqual(source[0]["version"], 1)
                    self.assertEqual(source[0]["snapshot_id"], before["tables"][self.tables[feed]["bronze"]]["current_snapshot_id"])
                    self.assertIsInstance(source[0]["position"], int)
                    self.assertGreaterEqual(source[0]["position"], 0)
                    self.assertIsInstance(source[0]["scan_all_files"], bool)
                normal_job = self.job(feed, layer)
                existing.run_ok(f"actual-replay-{feed}-{layer}", normal_job)
                after = self.capture(f"{feed}-{layer}-after-replay", feeds=(feed,))
                transition = assert_replay_completed(checkpoint, after["checkpoints"][path])
                self.save(f"{feed}-{layer}-checkpoint-transition", transition)
                old_table = before["tables"][self.tables[feed][layer]]
                new_table = after["tables"][self.tables[feed][layer]]
                self.assertEqual(sorted(map(canonical, old_table["rows"])),
                                 sorted(map(canonical, new_table["rows"])),
                                 "replay changed persisted content")
                if layer == "bronze":
                    self.assertEqual(old_table["snapshots"], new_table["snapshots"])
                    reconcile_bronze(self.events[feed], new_table["rows"], feed)
                else:
                    self.assert_content(f"{feed}-replay-reconciliation", after, feeds=(feed,))


if __name__ == "__main__":
    unittest.main()
