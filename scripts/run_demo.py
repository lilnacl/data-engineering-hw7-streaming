import json
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.common import (ANSWERS_TABLE, BOOTSTRAP, DECISION_GROUP, ROOT, SINK_GROUP,
                        catalog, create_answers_table, dump, event, records, validate)


def command(args, filename):
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, check=True)
    (ROOT / "logs" / filename).write_text(result.stdout + result.stderr)
    return result.stdout


def kafka_command(script, *args):
    return ["docker", "compose", "exec", "-T", "kafka", f"/opt/kafka/bin/{script}", *args]


def describe_groups(label):
    for group in (DECISION_GROUP, SINK_GROUP):
        command(kafka_command("kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092",
                              "--describe", "--group", group), f"{label}-{group}.txt")


def start(module, label):
    output = (ROOT / "logs" / f"{label}.log").open("w")
    process = subprocess.Popen([sys.executable, "-u", "-m", module], cwd=ROOT, stdout=output,
                               stderr=subprocess.STDOUT, start_new_session=True)
    output.close()
    return process


def progress(client, topic):
    partition = TopicPartition(topic, 0)
    _, end = client.get_watermark_offsets(partition, timeout=10, cached=False)
    committed = max(0, client.committed([partition], timeout=10)[0].offset)
    return {"end_offset": end, "committed_offset": committed, "lag": end - committed}


def run():
    logs = ROOT / "logs"
    logs.mkdir(exist_ok=True)
    if (logs / "control.jsonl").exists():
        raise FileExistsError("Журнал опыта уже существует; для нового опыта нужна чистая папка и пустые топики.")
    source = records(ROOT / "data/vacancies.jsonl")
    expected_ids = {row["vacancy_id"] for row in source}
    if len(source) != 150 or len(expected_ids) != 150:
        raise ValueError("Ожидалось 150 разных vacancy_id")
    for topic in ("vacancies", "answers"):
        command(kafka_command("kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--create",
            "--if-not-exists", "--topic", topic, "--partitions", "1", "--replication-factor", "1"), f"create-{topic}.txt")
        command(kafka_command("kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--describe",
                              "--topic", topic), f"describe-{topic}.txt")
    readers = {group: Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group,
                                "enable.auto.commit": False}) for group in (DECISION_GROUP, SINK_GROUP)}
    if progress(readers[DECISION_GROUP], "vacancies")["end_offset"] or progress(readers[SINK_GROUP], "answers")["end_offset"]:
        raise ValueError("Для независимого опыта нужны пустые топики")
    cat = catalog()
    unchanged = {name: cat.load_table(name).metadata_location for name in
                 ("bronze.vacancies", "silver.vacancies", "gold.stacks")}
    prefix = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    table = create_answers_table(cat, prefix)
    control = logs / "control.jsonl"
    started = time.monotonic()
    event(control, "started", prefix=prefix, table=ANSWERS_TABLE, expected=len(source))
    sink = start("src.sink", "sink-console")
    model = start("src.decision", "decision-console-before")
    producer = start("src.producer", "producer-console")
    metrics, killed, restarted = [], False, False
    killed_at = None
    resumed_at = None
    next_metric = 0
    try:
        while True:
            current = time.monotonic()
            elapsed = current - started
            if elapsed > 7200:
                raise TimeoutError("Опыт превысил два часа")
            events = records(logs / "decision.jsonl") if (logs / "decision.jsonl").exists() else []
            processed = [row for row in events if row["event"] == "processed"]
            if not killed and len(processed) >= 75:
                os.kill(model.pid, signal.SIGKILL)
                model.wait(timeout=15)
                killed_at = time.monotonic()
                killed = True
                before = progress(readers[DECISION_GROUP], "vacancies")
                event(control, "model_killed", pid=model.pid, processed=len(processed), **before)
                dump(ROOT / "evidence/pause.json", {"processed": len(processed), **before})
                describe_groups("paused")
                print(f"Остановка: обработано {len(processed)}, offset={before['committed_offset']}, lag={before['lag']}", flush=True)
                next_metric = 0
            if killed and not restarted and time.monotonic() - killed_at >= 120:
                describe_groups("before-restart")
                model = start("src.decision", "decision-console-after")
                resumed_at = time.monotonic()
                restarted = True
                event(control, "model_restarted", pid=model.pid, pause_seconds=resumed_at - killed_at,
                      group=DECISION_GROUP)
                print(f"Перезапуск после {resumed_at - killed_at:.3f} с с той же группой", flush=True)
                next_metric = 0
            if current >= next_metric:
                incoming = progress(readers[DECISION_GROUP], "vacancies")
                outgoing = progress(readers[SINK_GROUP], "answers")
                rows = cat.load_table(ANSWERS_TABLE).scan().count()
                metric = {"elapsed_seconds": time.monotonic() - started, "phase": "paused" if killed and not restarted else "running",
                          "vacancies": incoming, "answers": outgoing, "iceberg_rows": rows,
                          "not_in_iceberg": incoming["end_offset"] - rows}
                metrics.append(metric)
                dump(ROOT / "results/metrics.json", metrics)
                event(logs / "metrics.jsonl", "measurement", **metric)
                print(f"t={elapsed:.1f}s phase={metric['phase']} offset={incoming['committed_offset']} lag={incoming['lag']} iceberg={rows}", flush=True)
                next_metric = time.monotonic() + 10
            for label, process in (("producer", producer), ("sink", sink)):
                if process.poll() not in (None, 0):
                    raise RuntimeError(f"{label} завершился с кодом {process.returncode}; см. журнал")
            if (not killed or restarted) and model.poll() not in (None, 0):
                raise RuntimeError("Сервис модели завершился с ошибкой; см. журнал")
            if restarted and model.poll() == 0 and sink.poll() == 0 and producer.poll() == 0:
                break
            time.sleep(0.1)
        finished = time.monotonic()
        describe_groups("final")
        table = cat.load_table(ANSWERS_TABLE)
        answers = table.scan().to_arrow().to_pylist()
        for answer in answers:
            validate(answer, "answers")
        counts = Counter(answer["vacancy_id"] for answer in answers)
        missing = sorted(expected_ids - counts.keys())
        extra = sorted(counts.keys() - expected_ids)
        duplicates = {key: count for key, count in counts.items() if count > 1}
        events = records(logs / "decision.jsonl")
        starts = [index for index, row in enumerate(events) if row["event"] == "started"]
        after = events[starts[-1]:]
        first_received = next(row for row in after if row["event"] == "received")
        assignment = next(row for row in after if row["event"] == "assigned")
        paused = json.loads((ROOT / "evidence/pause.json").read_text())
        final_input = progress(readers[DECISION_GROUP], "vacancies")
        final_output = progress(readers[SINK_GROUP], "answers")
        active_seconds = (finished - started) - (resumed_at - killed_at)
        result = {"prefix": prefix, "table": ANSWERS_TABLE, "location": table.location(),
                  "sent": len(source), "iceberg_rows": len(answers), "unique_ids": len(counts),
                  "missing_ids": missing, "extra_ids": extra, "duplicates": duplicates,
                  "pause_seconds": resumed_at - killed_at, "paused_offset": paused["committed_offset"],
                  "first_offset_after_restart": first_received["offset"],
                  "restart_committed_offset": assignment["partitions"][0]["committed_offset"],
                  "final_vacancies": final_input, "final_answers": final_output,
                  "total_seconds": finished - started, "active_seconds": active_seconds,
                  "vacancies_per_active_minute": 60 * len(answers) / active_seconds,
                  "vacancies_per_total_minute": 60 * len(answers) / (finished - started),
                  "hw6_tables_unchanged": all(cat.load_table(name).metadata_location == location for name, location in unchanged.items()),
                  "answer_columns": table.schema().column_names}
        assert not missing and not extra and not duplicates and len(answers) == 150
        assert result["hw6_tables_unchanged"] and result["pause_seconds"] >= 120
        assert 70 <= result["paused_offset"] <= 80
        assert result["first_offset_after_restart"] == result["restart_committed_offset"] == result["paused_offset"]
        assert final_input["lag"] == final_output["lag"] == 0
        (ROOT / "results/answers.jsonl").write_text("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in sorted(answers, key=lambda row: row["vacancy_id"])))
        dump(ROOT / "results/final_check.json", result)
        dump(ROOT / "evidence/answer_snapshots.json", table.inspect.snapshots().to_pylist())
        dump(ROOT / "evidence/answer_table.json", {"schema": str(table.schema()), "location": table.location(),
                                                   "metadata_location": table.metadata_location})
        event(control, "finished", rows=len(answers), passed=True)
        print("Проверки пройдены:", json.dumps(result, ensure_ascii=False), flush=True)
    finally:
        for client in readers.values():
            client.close()
        for process in (producer, model, sink):
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=30)


if __name__ == "__main__":
    run()
