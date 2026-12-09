from pyiceberg.catalog.sql import SqlCatalog

from src.common import ANSWER_SCHEMA


def test_repeated_delivery_updates_one_row_and_preserves_other_ids(tmp_path):
    from src.sink import write_answers
    cat = SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=(tmp_path / "warehouse").as_uri())
    cat.create_namespace("streaming")
    table = cat.create_table("streaming.answers", schema=ANSWER_SCHEMA)
    base = {"vacancy_id": 1, "grade": "middle", "work_format": "офис",
            "model": "test", "answered_at": "2026-12-09T10:00:00Z"}
    write_answers(table, [base, base | {"vacancy_id": 2}, base])
    write_answers(table, [base | {"grade": "senior", "answered_at": "2026-12-09T10:00:01Z"}])
    rows = {r["vacancy_id"]: r for r in table.scan().to_arrow().to_pylist()}
    assert set(rows) == {1, 2}
    assert table.scan().count() == 2
    assert rows[1]["grade"] == "senior"
    assert rows[2]["grade"] == "middle"


def test_caught_up_waits_for_assignment_and_committed_offsets():
    from confluent_kafka import TopicPartition
    from src.sink import caught_up

    class Client:
        assigned = False
        offset = 150

        def assignment(self):
            return [TopicPartition("answers", 0)] if self.assigned else []

        def committed(self, partitions, timeout):
            return [TopicPartition("answers", 0, self.offset)]

        def get_watermark_offsets(self, partition, timeout, cached):
            return 0, 151

    client = Client()
    assert not caught_up(client)
    client.assigned = True
    assert not caught_up(client)
    client.offset = 151
    assert caught_up(client)
