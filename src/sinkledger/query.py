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
BOUND_MAX = 500200

_BUCKET = re.compile(r"^acct_\d{4}$", re.I)


def check(spec):
    """Return ``(ok, reason)`` for a question."""
    if not isinstance(spec, dict):
        return False, "bad_shape"
    if set(spec) != {"account", "min_cost", "rows"}:
        return False, "bad_fields"
    account = spec["account"]
    if not isinstance(account, str) or not _BUCKET.match(account):
        return False, "bad_account"
    bound = spec["min_cost"]
    if isinstance(bound, bool) or not isinstance(bound, int):
        return False, "bad_bound"
    if not 0 <= bound <= BOUND_MAX:
        return False, "bad_bound"
    rows = spec["rows"]
    if isinstance(rows, bool) or not isinstance(rows, int):
        return False, "bad_rows"
    if not 1 <= rows <= TAKE_MAX:
        return False, "bad_rows"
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
    account = spec["account"].lower()
    floor = spec["min_cost"]
    take = spec["rows"]
    key = (account, floor, take)
    cached = cache.fetch(key)
    if cached is not None:
        return cached
    budget.spend(1)
    hits = []
    for rid in index["postings"].get(account, ()):
        budget.spend(1)
        record = index["records_by_id"][rid]
        if record["cost"] < floor:
            break
        hits.append(_hit(record))
        if len(hits) >= take:
            break
    cache.store(key, hits)
    return hits
