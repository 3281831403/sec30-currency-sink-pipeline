"""Account postings over accepted records.

A question names one account, so every entry is filed under the
account it names.  Each bucket is ordered heaviest first, ties falling
back to the record key and then to intake order, so a reader can stop as soon
as the floor is crossed or the take is filled.

The payload is one compact JSON document: rows are positional arrays and the
account table is the only map, which keeps the bytes close to the data.
"""

from __future__ import annotations

import json

from . import Budget
from .ingest import GRADES, SINKS

_MAGIC = "SK1"
_FIELDS = ('id', 'seq', 'account', 'sink', 'amount', 'grade', 'cost')


def bucket_of(record):
    """The account one record belongs to."""
    return record["account"]


def rank_key(record):
    """Ordering key of one record: cost standing first, then the record key, then intake order."""
    return (-record['cost'], record['seq'], record['id'])


def _postings_of(records, by_id):
    postings = {}
    for record in records:
        postings.setdefault(record["account"], []).append(record["id"])
    for ids in postings.values():
        ids.sort(key=lambda rid: rank_key(by_id[rid]))
    return postings


def build(records, budget=None):
    """File every entry under its account; one unit per record and per
    filing."""
    budget = budget if budget is not None else Budget()
    by_id = {record["id"]: record for record in records}
    postings = {}
    for record in records:
        budget.spend(1)
        bucket = bucket_of(record)
        budget.spend(1)
        postings.setdefault(bucket, []).append(record["id"])
    for ids in postings.values():
        ids.sort(key=lambda rid: rank_key(by_id[rid]))
    return {
        "records": list(records),
        "records_by_id": by_id,
        "postings": postings,
        "vocab": sorted(postings),
    }


def serialize(index):
    """Write the index out as bytes."""
    vocab = list(index["vocab"])
    slot = {name: pos for pos, name in enumerate(vocab)}
    rows = [
        [
            record["id"],
            record["seq"],
            slot[record["account"]],
            SINKS.index(record["sink"]),
            record["amount"],
            GRADES.index(record["grade"]),
            record["cost"],
        ]
        for record in index["records"]
    ]
    payload = {
        "m": _MAGIC,
        "f": list(_FIELDS),
        "a": vocab,
        "r": rows,
    }
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def deserialize(data):
    """Rebuild an index from :func:`serialize` output."""
    payload = json.loads(data.decode("utf-8"))
    if payload.get("m") != _MAGIC:
        raise ValueError("unknown index payload")
    vocab = list(payload["a"])
    records = []
    for row in payload["r"]:
        rid, seq, account, sink, amount, grade, cost = row
        records.append({
            "id": rid,
            "seq": seq,
            "account": vocab[account],
            "sink": SINKS[sink],
            "amount": amount,
            "grade": GRADES[grade],
            "cost": cost,
        })
    by_id = {record["id"]: record for record in records}
    return {
        "records": records,
        "records_by_id": by_id,
        "postings": _postings_of(records, by_id),
        "vocab": sorted(vocab),
    }
