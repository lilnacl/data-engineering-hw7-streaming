import json
import os
from datetime import datetime, timezone
from pathlib import Path

import jsonschema
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType


ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
DECISION_GROUP = "hw7-decision"
SINK_GROUP = "hw7-sink"
ANSWERS_TABLE = os.getenv("ANSWERS_TABLE", "streaming.answers_hw7")
ANSWER_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
    identifier_field_ids=[1],
)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def dump(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")


def event(path, kind, **values):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    row = {"at": now(), "event": kind, **values}
    with path.open("a") as handle:
        handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def records(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def validate(payload, topic):
    schema = json.loads((ROOT / "schemas" / f"{topic}.json").read_text())
    jsonschema.validate(payload, schema, format_checker=jsonschema.FormatChecker())
    timestamp = payload["sent_at" if topic == "vacancies" else "answered_at"]
    try:
        if "T" not in timestamp:
            raise ValueError("нет времени")
        datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError as error:
        raise jsonschema.ValidationError("Ожидается время ISO 8601") from error


def send(producer, topic, payload):
    errors = []
    producer.produce(topic, key=str(payload["vacancy_id"]).encode(),
                     value=json.dumps(payload, ensure_ascii=False).encode(),
                     on_delivery=lambda error, message: errors.append(str(error)) if error else None)
    if producer.flush(30) or errors:
        raise RuntimeError(f"Kafka не подтвердила запись: {errors}")


def catalog():
    shared = Path(os.getenv("HW6_DIR", str(ROOT.parent / "ДЗ6"))).resolve()
    database = shared / "catalog/catalog.db"
    if not database.exists():
        raise FileNotFoundError("Не найден существующий каталог ДЗ6; задайте HW6_DIR.")
    credentials = json.loads((shared / ".work/credentials.json").read_text())
    return load_catalog("hw6", **{
        "type": "sql", "uri": f"sqlite:///{database}",
        "warehouse": "s3://hh-hw6/warehouse", "s3.endpoint": credentials["endpoint"],
        "s3.access-key-id": credentials["access"], "s3.secret-access-key": credentials["secret"],
        "s3.region": "us-east-1", "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.force-virtual-addressing": "false",
    })


def create_answers_table(cat, prefix):
    namespace, _ = ANSWERS_TABLE.split(".")
    cat.create_namespace_if_not_exists(namespace)
    if cat.table_exists(ANSWERS_TABLE):
        table = cat.load_table(ANSWERS_TABLE)
        if table.scan().count():
            raise ValueError("Таблица ответов уже заполнена; укажите новое ANSWERS_TABLE для независимого опыта.")
        return table
    return cat.create_table(ANSWERS_TABLE, schema=ANSWER_SCHEMA,
        location=f"s3://hh-hw6/hw7/{prefix}/answers",
        properties={"format-version": "2", "write.format.default": "parquet"})
