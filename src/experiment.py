from time import perf_counter

from .common import ROOT, dump, event, records
from .model import Model, clean_text, split_text


def run():
    source = records(ROOT / "data/vacancies.jsonl")
    longest = sorted(source, key=lambda row: (-len(row["description"]), -row["vacancy_id"]))[:20]
    model = Model()
    # Загрузка весов и первичная компиляция не входят в сравнение двух способов чтения текста.
    model.ask("Go developer", "Полностью удалённая работа.", "work_format")
    results = []
    started = perf_counter()
    for index, row in enumerate(longest):
        # Чередование порядка уменьшает влияние кэша и прогрева на одно из условий.
        modes = [False, True] if index % 2 == 0 else [True, False]
        answers = {mode: model.work_format(row["name"], row["description"], chunked=mode) for mode in modes}
        result = {"vacancy_id": row["vacancy_id"], "name": row["name"],
                  "raw_chars": len(row["description"]), "plain_chars": len(clean_text(row["description"])),
                  "parts": len(split_text(clean_text(row["description"]))),
                  "whole": answers[False], "chunks": answers[True],
                  "changed": answers[False]["value"] != answers[True]["value"]}
        results.append(result)
        dump(ROOT / "results/long_text_details.json", results)
        event(ROOT / "logs/experiment.jsonl", "compared", number=index + 1, vacancy_id=row["vacancy_id"],
              whole=result["whole"]["value"], chunks=result["chunks"]["value"], changed=result["changed"])
        print(f"{index + 1}/20: {row['vacancy_id']} whole={result['whole']['value']} chunks={result['chunks']['value']}", flush=True)
    whole_seconds = sum(row["whole"]["seconds"] for row in results)
    chunks_seconds = sum(row["chunks"]["seconds"] for row in results)
    summary = {"model": model.model, "sample": "20 самых длинных исходных description среди сохранённых 150 вакансий",
               "count": len(results), "changed": sum(row["changed"] for row in results),
               "whole_seconds": whole_seconds, "chunks_seconds": chunks_seconds,
               "time_ratio": chunks_seconds / whole_seconds, "wall_seconds": perf_counter() - started,
               "chunk_chars": 1800, "overlap_chars": 200, "warmup_excluded": True}
    dump(ROOT / "results/long_text_summary.json", summary)
    print(summary, flush=True)


if __name__ == "__main__":
    run()
