import pytest
from jsonschema import ValidationError

from src.common import validate


def answer():
    return {"vacancy_id": 1, "grade": "middle", "work_format": "удалённо",
            "model": "qwen3:0.6b", "answered_at": "2026-12-09T10:00:00Z"}


def test_answer_schema_accepts_exact_fields():
    validate(answer(), "answers")


@pytest.mark.parametrize("patch", [{"grade": "unknown"}, {"work_format": "remote"},
                                  {"answered_at": "not a date"}, {"vacancy_id": True}, {"extra": 1}])
def test_answer_schema_rejects_bad_labels_time_and_extra_fields(patch):
    with pytest.raises(ValidationError):
        validate(answer() | patch, "answers")


def test_input_has_only_requested_fields():
    message = {"vacancy_id": 1, "name": "Go", "description": "Описание", "sent_at": "2026-12-09T10:00:00Z"}
    validate(message, "vacancies")
    with pytest.raises(ValidationError):
        validate(message | {"published_at": "2024-09-11"}, "vacancies")
