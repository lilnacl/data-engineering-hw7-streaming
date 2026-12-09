from datetime import date

import pytest


def test_sort_then_exact_description_deduplication():
    from src.data import select_vacancies
    rows = [
        {"vacancy_id": 9, "published_at": date(2024, 9, 10), "description": "same", "name": "old"},
        {"vacancy_id": 12, "published_at": date(2024, 9, 11), "description": "same", "name": "keep"},
        {"vacancy_id": 11, "published_at": date(2024, 9, 11), "description": " other ", "name": "second"},
        {"vacancy_id": 10, "published_at": date(2024, 9, 11), "description": "other", "name": "third"},
    ]
    result = select_vacancies(rows, 3)
    assert [r["vacancy_id"] for r in result] == [12, 11, 10]
    assert result[0]["name"] == "keep"
    assert result[1]["description"] != result[2]["description"]


def test_source_rejects_too_few_unique_descriptions():
    from src.data import select_vacancies
    with pytest.raises(ValueError, match="уникаль"):
        select_vacancies([{"vacancy_id": 1, "published_at": date(2024, 1, 1), "name": "Go", "description": "a"}], 150)


def test_numeric_id_order_and_limit_after_deduplication():
    from src.data import select_vacancies
    rows = [{"vacancy_id": n, "published_at": date(2024, 1, 1), "name": "Go", "description": str(n)} for n in [2, 9, 10]]
    assert [r["vacancy_id"] for r in select_vacancies(rows, 2)] == [10, 9]
