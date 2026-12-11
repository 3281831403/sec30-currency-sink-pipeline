"""Currency sink entries.

Targets:
  accuracy      overlap against an independent reading, positions exact
  latency       question units, warm re-asks nearly free, tenfold scale
  payload       serialized bytes, round trip, stability
  intake        units for the base batch, no work for refused lines
  consistency   store, index and the reference agree at every capacity;
                a returned list belongs to its caller
  robustness    broken lines and malformed questions refused, no trace
  determinism   two runs over one batch render identical bytes and text
  observability the summary carries every documented column
"""

from __future__ import annotations

import json
import random
import re

from sinkledger import pipeline

NAME = "sec30-currency-sink-pipeline"
CORPUS = 420
BAD = 18
QUERIES = 36
CAPACITY = 8

LARGE_CORPUS = 4200
LARGE_BAD = 180
LARGE_QUERIES = 360

ACC_MIN = 0.95
QOPS_MAX = 312
QOPS_ONE_MAX = 98
WARM_RATIO_MAX = 0.05
BYTES_MAX = 22042
BUILD_MAX = 2130
LARGE_QOPS_MAX = 3223
LARGE_MEM_MAX = 2411364
ACCEPTED = 402
LARGE_ACCEPTED = 4020

CAPACITIES = (0, 2, 4, 6)

ACCOUNTS = ('acct_0193', 'acct_0277', 'acct_0342', 'acct_0418', 'acct_0551', 'acct_0689', 'acct_0724', 'acct_0856')
BUCKETS = ACCOUNTS  # the buckets a question may name
FLOORS = (0, 80000, 180000, 320000)
TAKE_MAX = 40
SINKS = ("repair", "vendor", "tax", "toll")
GRADES = ("A", "B", "C", "D", "E")
GRADE = {"A": 4, "B": 3, "C": 2, "D": 1, "E": 0}
SINK = {"repair": 12, "vendor": 7, "tax": 3, "toll": 1}


BAD_LINES = [
    'no-spaces-here',
    '000417 acct_0193 repair 4200',
    '000417 acct_0193 repair 4200 B extra',
    '0004170 acct_0193 repair 4200 B',
    '000000 acct_0193 repair 4200 B',
    '00041x acct_0193 repair 4200 B',
    '000417 acct-0193 repair 4200 B',
    '000417 acct_0193X repair 4200 B',
    '000417 acct_0193 Repair 4200 B',
    '000417 acct_0193 refund 4200 B',
    '000417 acct_0193 repair 0 B',
    '000417 acct_0193 repair 500001 B',
    '000417 acct_0193 repair 4200 F',
    '000417 acct_0193 repair 42x0 B',
    '000417 acct_0193 repair 4200',
    '000417 acct_0193 repair -4200 B',
    '000417  repair 4200 B',
    '000417 acct_0193 repair 4200 b',
]

MALFORMED = BAD_LINES * 2

_ACCOUNT = re.compile(r"^acct_\d{4}$", re.I)

FIELDS = ('id', 'seq', 'account', 'sink', 'amount', 'grade', 'cost')

EXPECTED_FIELDS = {
    "accepted",
    "rejected",
    "reject_reasons",
    "entries",
    "accounts",
    "queries",
    "rows",
    "store_hits",
    "store_misses",
    "top_sinks",
    "revision",
}

CODES = ('bad_fields', 'bad_seq', 'bad_account', 'bad_sink', 'bad_amount', 'bad_grade')


def make_lines(seed, n):
    """Deterministic batch of well formed 货币回收流水 records."""
    rng = random.Random(seed)

    def vary(text, lower=True):
        if rng.random() < 0.10:
            return text.lower() if lower else text.upper()
        return text

    seq = 1000
    out = []
    for _ in range(n):
        seq += rng.randint(1, 9)
        out.append("%s %s %s %s %s" % ("%06d" % seq, vary(rng.choice(ACCOUNTS), False), rng.choice(SINKS), str(rng.randint(1, 500000)), rng.choice(GRADES)))
    return out


def bad_lines():
    """Broken lines spread over the six refusal codes."""
    return list(BAD_LINES)


def batch_with_rejects(seed, total, broken):
    """A batch of ``total`` lines that carries ``broken`` broken ones."""
    good = make_lines(seed, total - broken)
    half = len(good) // 2
    noisy = bad_lines() * (broken // len(bad_lines()))
    return good[:half] + noisy + good[half:]


def case_variant(seed, n):
    """The batch with the bucket field spelled the other way."""
    out = []
    for line in make_lines(seed, n):
        parts = line.split(" ")
        parts[1] = parts[1].upper()
        out.append(" ".join(parts))
    return out


def parse_reference(lines):
    """Independent reading of a batch, used as ground truth."""
    records = []
    for line in lines:
        parts = line.strip().split(" ")
        if len(parts) != 5:
            continue
        seq, account, sink, amount, grade = parts
        if not (seq.isdigit() and len(seq) <= 6):
            continue
        seq = int(seq)
        if not 1 <= seq <= 999999:
            continue
        account = account.lower()
        if not _ACCOUNT.match(account):
            continue
        if sink not in SINKS:
            continue
        if not (amount.isdigit()):
            continue
        amount = int(amount)
        if not 1 <= amount <= 500000:
            continue
        if grade not in GRADES:
            continue
        cost = amount + GRADE[grade] * 50 + SINK[sink]
        records.append({
            "id": len(records),
            "seq": seq,
            "account": account,
            "sink": sink,
            "amount": amount,
            "grade": grade,
            "cost": cost,
        })
    return records


def sort_key(row):
    return (-row['cost'], row['seq'], row['id'])


def reference_hits(records, spec):
    hits = [
        {name: row[name] for name in FIELDS}
        for row in records
        if row["account"] == spec["account"]
        and row["cost"] >= spec["min_cost"]
    ]
    hits.sort(key=sort_key)
    return hits[: spec["rows"]]


def spec_at(bucket, bound, take):
    return {"account": bucket, "min_cost": bound, "rows": take}


def make_specs(seed, n, take=5):
    rng = random.Random(seed)
    return [spec_at(rng.choice(BUCKETS), rng.choice(FLOORS), take)
            for _ in range(n)]


def f1(got, want):
    got_ids = {hit["id"] for hit in got}
    want_ids = {hit["id"] for hit in want}
    if not want_ids:
        return 1.0 if not got_ids else 0.0
    if not got_ids:
        return 0.0
    common = len(got_ids & want_ids)
    if not common:
        return 0.0
    precision = common / len(got_ids)
    recall = common / len(want_ids)
    return 2 * precision * recall / (precision + recall)


def ids(hits):
    return [hit["id"] for hit in hits]


BAD_SPECS = [
    "not a question",
    None,
    17,
    {},
    {"account": BUCKETS[0], "min_cost": FLOORS[1]},
    {"account": BUCKETS[0], "min_cost": FLOORS[1], "rows": 5, "extra": 1},
    {"account": "", "min_cost": FLOORS[1], "rows": 5},
    {"account": "nope", "min_cost": FLOORS[1], "rows": 5},
    {"account": BUCKETS[0], "min_cost": FLOORS[1], "rows": 0},
    {"account": BUCKETS[0], "min_cost": FLOORS[1], "rows": TAKE_MAX + 1},
    {"account": BUCKETS[0], "min_cost": -1, "rows": 5},
    {"account": BUCKETS[0], "min_cost": 500201, "rows": 5},
    {"account": BUCKETS[0], "min_cost": True, "rows": 5},
    {"account": BUCKETS[0], "min_cost": FLOORS[1], "rows": True},
    {"account": 7, "min_cost": FLOORS[1], "rows": 5},
]



def test_batch_reports_clean_and_broken_lines():
    lines = make_lines(11, 46) + bad_lines()
    state = pipeline.build(lines)
    report = pipeline.summarize(state)
    assert report["accepted"] == 46
    assert report["rejected"] == BAD
    assert report["entries"] == 46
    assert sum(report["reject_reasons"].values()) == BAD


def test_hit_shape_and_ranking():
    lines = make_lines(12, 120)
    reference = parse_reference(lines)
    state = pipeline.build(lines)
    spec = spec_at(BUCKETS[0], FLOORS[0], 5)
    answer = pipeline.search(state, spec)
    assert answer["ok"] is True
    hits = answer["hits"]
    want = reference_hits(reference, spec)
    assert isinstance(hits, list)
    assert hits
    assert len(hits) <= 5
    for hit in hits:
        assert set(hit) == set(FIELDS)
        assert isinstance(hit["id"], int) and not isinstance(hit["id"], bool)
        assert hit["account"] == BUCKETS[0]
    assert [sort_key(hit) for hit in hits] == [sort_key(hit) for hit in want]


def test_bound_narrows_the_bucket():
    lines = make_lines(13, 160)
    reference = parse_reference(lines)
    state = pipeline.build(lines)
    spec = spec_at(BUCKETS[1], FLOORS[2], 8)
    got = [hit["id"] for hit in pipeline.search(state, spec)["hits"]]
    want = [hit["id"] for hit in reference_hits(reference, spec)]
    assert got == want
    assert all(hit["cost"] >= FLOORS[2]
               for hit in pipeline.search(state, spec)["hits"])


def test_broken_lines_stay_out_of_the_payload():
    good = make_lines(14, 24)
    lines = good[:12] + bad_lines() + good[12:]
    state = pipeline.build(lines)
    report = pipeline.summarize(state)
    assert report["accepted"] == 24
    assert report["rejected"] == BAD
    assert report["entries"] == 24


def test_summary_column_set():
    lines = make_lines(15, 40)
    state = pipeline.build(lines)
    report = pipeline.summarize(state)
    assert set(report) == EXPECTED_FIELDS
    assert report["revision"] == "1"
    assert report["accepted"] == 40
    assert isinstance(report["top_sinks"], list)
    assert len(report["top_sinks"]) <= 3
    rendered = pipeline.text(state)
    assert json.loads(rendered)["accepted"] == 40
