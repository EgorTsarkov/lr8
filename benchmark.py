import json
import statistics
import uuid
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parent
COMMON = "use_query_cache=0, use_query_condition_cache=0, max_threads=2"
PREDICATE = "event_time >= '2025-06-16 00:00:00' AND event_time < '2025-06-17 00:00:00'"
CLEAN = f"SELECT count(), sum(volume) FROM storage.sp500_clean WHERE {PREDICATE}"
TESTS = {
    "raw": """SELECT count(), sum(v) FROM staging.sp500_classified
WHERE error_reason='' AND ts >= '2025-06-16 00:00:00' AND ts < '2025-06-17 00:00:00'""",
    "base": CLEAN + " SETTINGS optimize_use_projections=0, use_skip_indexes=0",
    "projection": CLEAN + " SETTINGS optimize_use_projections=1, use_skip_indexes=1",
    "mart": """SELECT sum(events), sum(shares) FROM data_marts.v_sp500_daily
WHERE period='2025-06-16'""",
    "skip_off": """SELECT count(), sum(volume) FROM storage.sp500_clean
WHERE volume >= 300000000 SETTINGS optimize_use_projections=0, use_skip_indexes=0""",
    "skip_on": """SELECT count(), sum(volume) FROM storage.sp500_clean
WHERE volume >= 300000000 SETTINGS optimize_use_projections=0, use_skip_indexes=1""",
}


def query(text, qid=None):
    url = "http://127.0.0.1:18123/" + ("?query_id=" + qid if qid else "")
    request = Request(url, data=text.encode(), headers={"X-ClickHouse-User": "lab",
                                                       "X-ClickHouse-Key": "sp500demo"})
    try:
        with urlopen(request, timeout=60) as response:
            return response.read().decode().strip()
    except HTTPError as exc:
        raise RuntimeError(exc.read().decode()) from exc


def main():
    folder = ROOT / "measurements"
    folder.mkdir(exist_ok=True)
    tag = "lr8_" + uuid.uuid4().hex[:12] + "_"
    tests = {k: v + (", " if " SETTINGS " in v else " SETTINGS ") + COMMON for k,v in TESTS.items()}
    plans = []
    for key in ["base", "projection", "skip_on"]:
        plans.append(key + "\n" + query("EXPLAIN indexes=1, projections=1 " + tests[key] + " FORMAT TSVRaw"))
    (folder/"plans.txt").write_text("\n\n".join(plans)+"\n", encoding="utf-8")
    outputs = {}
    for trial in range(8):
        items = list(tests.items())
        for key, text in items[trial % 6:] + items[:trial % 6]:
            result = query(text, tag + key + "_" + str(trial))
            if result != outputs.setdefault(key, result):
                raise ValueError("Данные менялись во время измерения")
    if len({outputs[k] for k in ("raw","base","projection","mart")}) != 1 or outputs["skip_on"] != outputs["skip_off"]:
        raise ValueError(outputs)
    if outputs["raw"].split()[0] == "0":
        raise RuntimeError("Отсутствуют данные за выбранный день")
    query("SYSTEM FLUSH LOGS")
    read_log = f"""SELECT query_id, query_duration_ms, read_rows, read_bytes, projections
FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'{tag}')
ORDER BY query_id FORMAT JSONEachRow"""
    rows = [json.loads(line) for line in query(read_log).splitlines()]
    if len(rows) != len(tests)*8:
        raise RuntimeError(f"В журнале {len(rows)} строк вместо 48")
    summary = {}
    for key in tests:
        group = [r for r in rows if r["query_id"].startswith(tag + key + "_")
                 and not r["query_id"].endswith("_0")]
        assert len(group) == 7
        summary[key] = {k:statistics.median(int(x[k]) for x in group)
                        for k in ["query_duration_ms","read_rows","read_bytes"]}
        summary[key]["result"] = outputs[key].split()
    for name,obj in [("query_log",rows),("median",summary)]:
        (folder/(name+".json")).write_text(json.dumps(obj,indent=2)+"\n",encoding="utf-8")
    print(json.dumps(summary,indent=2))


if __name__ == "__main__":
    main()
