import json
import time

import pyarrow as pa
from confluent_kafka import Consumer

from .common import ANSWERS_TABLE, BOOTSTRAP, ROOT, SINK_GROUP, catalog, event, validate


def write_answers(table, answers):
    for answer in answers:
        validate(answer, "answers")
    # Повтор после сбоя между записью и commit offset не создаёт вторую строку.
    # Внутри одной пачки оставляем последнее сообщение для каждого vacancy_id.
    unique = {answer["vacancy_id"]: answer for answer in answers}
    arrow = pa.Table.from_pylist(list(unique.values()), schema=table.schema().as_arrow())
    table.upsert(arrow, join_cols=["vacancy_id"])


def caught_up(consumer):
    partitions = consumer.assignment()
    if not partitions:
        return False
    committed = consumer.committed(partitions, timeout=10)
    return all(part.offset >= consumer.get_watermark_offsets(part, timeout=10, cached=False)[1]
               for part in committed)


def run():
    settings = json.loads((ROOT / "results/model_choice.json").read_text())
    cat = catalog()
    table = cat.load_table(ANSWERS_TABLE)
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": SINK_GROUP,
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000})
    consumer.subscribe(["answers"])
    log = ROOT / "logs/sink.jsonl"
    event(log, "started", group=SINK_GROUP, table=ANSWERS_TABLE)
    pending = []
    last_write = time.monotonic()
    try:
        while True:
            message = consumer.poll(0.2)
            if message is not None:
                if message.error():
                    raise RuntimeError(str(message.error()))
                pending.append(message)
            if pending and (len(pending) >= 5 or time.monotonic() - last_write >= 1):
                answers = [json.loads(msg.value()) for msg in pending]
                write_answers(table, answers)
                # Топик имеет один раздел; offset последнего сообщения покрывает записанную пачку.
                consumer.commit(message=pending[-1], asynchronous=False)
                count = table.scan().count()
                event(log, "written", messages=len(pending), rows=count,
                      last_offset=pending[-1].offset(), snapshot_id=table.current_snapshot().snapshot_id)
                pending.clear()
                last_write = time.monotonic()
                print(f"Sink: rows={count}", flush=True)
            if (message is None and not pending and table.scan().count() == settings["expected"]
                    and caught_up(consumer)):
                event(log, "finished", rows=settings["expected"])
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
