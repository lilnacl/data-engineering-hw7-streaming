from confluent_kafka import Producer

from .common import BOOTSTRAP, ROOT, event, now, records, send, validate


def run():
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    log = ROOT / "logs/producer.jsonl"
    source = records(ROOT / "data/vacancies.jsonl")
    for number, row in enumerate(source, 1):
        payload = {key: row[key] for key in ("vacancy_id", "name", "description")}
        payload["sent_at"] = now()
        validate(payload, "vacancies")
        send(producer, "vacancies", payload)
        event(log, "sent", number=number, vacancy_id=row["vacancy_id"])
    event(log, "finished", sent=len(source))
    print(f"Producer: отправлено {len(source)} вакансий", flush=True)


if __name__ == "__main__":
    run()
