"""Intake for currency sink entries.

One line carries 5 facts between the documented separators:
``000417 acct_0193 repair 4200 B``.

The numbers are plain decimals; the seq is at most 6 digits. The account field
is printed the way the caller spelled it, so it is folded to lower on the way
in.

A tap forwards a clipped line now and then when the buffer wraps, so a line is
taken whole or refused under the code of the first rule it broke.
"""

from __future__ import annotations

import re

from . import Budget

SINKS = ('repair', 'vendor', 'tax', 'toll')
GRADES = ('A', 'B', 'C', 'D', 'E')
GRADE = {"A": 4, "B": 3, "C": 2, "D": 1, "E": 0}
SINK = {"repair": 12, "vendor": 7, "tax": 3, "toll": 1}


_ACCOUNT = re.compile(r"^acct_\d{4}$", re.I)


def score_of(seq, account, sink, amount, grade):
    """Drain value of one entry.  The amount carries the bulk, the grade adds a
    class premium and the sink adds a small weight; the sum stays well under
    the ceiling a question may name.
    """
    return amount + GRADE[grade] * 50 + SINK[sink]


def parse(lines, budget=None):
    """Split raw lines into records; returns ``(records, reasons)``."""
    budget = budget if budget is not None else Budget()
    records = []
    reasons = {}

    def refuse(code):
        reasons[code] = reasons.get(code, 0) + 1

    for line in lines:
        budget.spend(1)
        parts = line.strip().split(" ")
        if len(parts) != 5:
            refuse("bad_fields")
            continue
        seq, account, sink, amount, grade = parts
        if not seq.isdigit() or len(seq) > 6:
            refuse("bad_seq")
            continue
        seq = int(seq)
        if not 1 <= seq <= 999999:
            refuse("bad_seq")
            continue
        account = account.lower()
        if not _ACCOUNT.match(account):
            refuse("bad_account")
            continue
        if sink not in SINKS:
            refuse("bad_sink")
            continue
        if not amount.isdigit():
            refuse("bad_amount")
            continue
        amount = int(amount)
        if not 1 <= amount <= 500000:
            refuse("bad_amount")
            continue
        if grade not in GRADES:
            refuse("bad_grade")
            continue
        cost = score_of(seq, account, sink, amount, grade)
        budget.spend(2)
        records.append({
            "id": len(records),
            "seq": seq,
            "account": account,
            "sink": sink,
            "amount": amount,
            "grade": grade,
            "cost": cost,
        })
    return records, reasons
