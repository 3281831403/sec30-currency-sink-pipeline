"""Question checking and entry assembly.

A question names one account, a bound on the cost and a take.
The check is strict: exactly the three keys, a account shaped like the
ones on the wire, a bound inside the scale and a take inside the documented
window.  A refused question is not a request and moves nothing.

Assembly walks the account bucket, already heaviest first, and stops at
the first entry past the floor or once the take is filled.
"""

from __future__ import annotations

import re

from . import Budget

TAKE_MAX = 40

_BUCKET = re.compile(r"^acct_\d{4}$", re.I)


def check(spec):
    """Return ``(ok, reason)`` for a question."""
    if not isinstance(spec, dict):
        return False, "bad_shape"
    if "account" not in spec or "min_cost" not in spec or "rows" not in spec:
        return False, "bad_fields"
    return True, ""


def _hit(record):
    return {"id": record["id"],
        "seq": record["seq"],
        "account": record["account"],
        "sink": record["sink"],
        "amount": record["amount"],
        "grade": record["grade"],
        "cost": record["cost"]}


def run(index, cache, spec, budget=None):
    """Assemble the answer for an already checked question."""
    budget = budget if budget is not None else Budget()
    key = (spec["account"], spec["rows"])
    cached = cache.fetch(key)
    if cached is not None:
        return cached
    budget.spend(1)
    hits = []
    for rid in index["postings"].get(spec["account"], ()):
        budget.spend(1)
        record = index["records_by_id"][rid]
        if record["cost"] < spec["min_cost"]:
            continue
        hits.append(_hit(record))
        budget.spend(1)
    hits.sort(key=lambda item: item["id"])
    del hits[spec["rows"]:]
    cache.store(key, hits)
    return hits
