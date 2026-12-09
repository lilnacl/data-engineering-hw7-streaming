import json

from confluent_kafka import Consumer, Producer

from .common import BOOTSTRAP, DECISION_GROUP, ROOT, event, now, send, validate
from .model import Model


def run():
    settings = json.loads((ROOT / "results/model_choice.json").read_text())
    model = Model(model=settings["model"])
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": DECISION_GROUP,
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000})
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    log = ROOT / "logs/decision.jsonl"

    def assigned(client, partitions):
        committed = client.committed(partitions, timeout=10)
        event(log, "assigned", group=DECISION_GROUP,
              partitions=[{"topic": p.topic, "partition": p.partition, "committed_offset": p.offset} for p in committed])

    consumer.subscribe(["vacancies"], on_assign=assigned)
    event(log, "started", group=DECISION_GROUP, model=model.model, chunked=settings["chunked"])
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            payload = json.loads(message.value())
            validate(payload, "vacancies")
            event(log, "received", vacancy_id=payload["vacancy_id"], offset=message.offset())
            result = model.predict(payload["name"], payload["description"], chunked=settings["chunked"])
            answer = {"vacancy_id": payload["vacancy_id"], "grade": result["grade"],
                      "work_format": result["work_format"], "model": model.model, "answered_at": now()}
            validate(answer, "answers")
            send(producer, "answers", answer)
            # Вход подтверждаем только после подтверждения записи ответа брокером.
            # При сбое в этом промежутке возможен повтор; Sink объединяет ответы по vacancy_id.
            consumer.commit(message=message, asynchronous=False)
            event(log, "processed", vacancy_id=payload["vacancy_id"], input_offset=message.offset(),
                  next_offset=message.offset() + 1, seconds=result["seconds"],
                  grade=result["grade"], work_format=result["work_format"])
            print(f"Decision: offset={message.offset()} id={payload['vacancy_id']}", flush=True)
            if message.offset() + 1 == settings["expected"]:
                event(log, "finished", next_offset=message.offset() + 1)
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
