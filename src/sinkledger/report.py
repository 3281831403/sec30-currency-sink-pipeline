"""Run summary.

A handful of counters an operator copies into a ticket, the store counters and
the three busiest buckets.  The text form is the same document with sorted
keys.
"""

from __future__ import annotations

import json

from . import __version__


def build(state):
    """Collect the counters for a run."""
    stats = state["stats"]
    cache = state["cache"]
    index = state["index"]
    sinks = {}
    for record in index["records"]:
        sinks[record["sink"]] = sinks.get(record["sink"], 0) + 1
    busiest = sorted(sinks.items(), key=lambda item: (-item[1], item[0]))
    return {
        "accepted": int(stats.get("accepted", 0)),
        "rejected": int(stats.get("rejected", 0)),
        "reject_reasons": dict(stats.get("reject_reasons", {})),
        "entries": len(index["records"]),
        "accounts": list(index["vocab"]),
        "queries": int(stats.get("requests", 0)),
        "rows": int(stats.get("hits", 0)),
        "store_hits": cache.hits,
        "store_misses": cache.misses,
        "top_sinks": [name for name, _ in busiest[:3]],
        "revision": __version__,
    }


def render(report):
    """Render a summary as text."""
    return json.dumps(report, indent=1, sort_keys=True)
