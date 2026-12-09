import json
import hashlib

from .common import ROOT, catalog, dump


def select_vacancies(rows, limit=150):
    ordered = sorted(rows, key=lambda row: (row["published_at"], int(row["vacancy_id"])), reverse=True)
    selected, seen = [], set()
    for row in ordered:
        # Сравниваем исходные описания целиком: HTML, пробелы и регистр до дедупликации не меняем.
        if row["description"] in seen:
            continue
        seen.add(row["description"])
        selected.append(row)
        if len(selected) == limit:
            return selected
    raise ValueError(f"Недостаточно уникальных описаний: {len(selected)} вместо {limit}")


def prepare():
    table = catalog().load_table("silver.vacancies")
    rows = table.scan(selected_fields=("vacancy_id", "name", "description", "published_at")).to_arrow().to_pylist()
    selected = select_vacancies(rows)
    if any(not row["description"] for row in selected):
        raise ValueError("В отобранных вакансиях есть пустые описания")
    destination = ROOT / "data/vacancies.jsonl"
    destination.parent.mkdir(exist_ok=True)
    destination.write_text("".join(json.dumps(row, ensure_ascii=False, default=str) + "\n" for row in selected))
    manifest = {
        "source_table": "silver.vacancies", "silver_snapshot": table.current_snapshot().snapshot_id,
        "source_rows": len(rows), "unique_descriptions": len({row["description"] for row in rows}),
        "selected": len(selected), "sort": ["published_at DESC", "vacancy_id DESC"],
        "deduplication": "Точное равенство исходного description; после сортировки сохраняется первая строка.",
        "first_date": selected[0]["published_at"], "last_date": selected[-1]["published_at"],
        "vacancy_ids": [row["vacancy_id"] for row in selected],
        "source_file": "data/vacancies.jsonl",
        "source_file_sha256": hashlib.sha256(destination.read_bytes()).hexdigest(),
    }
    dump(ROOT / "evidence/source.json", manifest)
    print(json.dumps({k: v for k, v in manifest.items() if k != "vacancy_ids"}, ensure_ascii=False, default=str), flush=True)


if __name__ == "__main__":
    prepare()
