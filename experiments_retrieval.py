"""CPI ID recall for raw BM25, not full tool-call accuracy.

Use the same CPI questions as score.py. The index also includes labor series,
but those and questions without a series ID are outside the CPI denominator.
"""

import json
import math
import re
import sys
from collections import Counter

sys.path.insert(0, "src")
from bls_data.items import canonical_names

# ── Build BM25 over the catalog ──
ID_TO_NAME = canonical_names()                         # {series_id: item_name}
NAME_TO_ID = {v: k for k, v in ID_TO_NAME.items()}     # {item_name: series_id}

TOK = re.compile(r"[a-z0-9]+")


def tok(s):
    return TOK.findall(s.lower())


_names = list(NAME_TO_ID)
_docs = [tok(n) for n in _names]
_N = len(_docs)
_avgdl = sum(len(d) for d in _docs) / _N
_df = Counter()
for d in _docs:
    for w in set(d):
        _df[w] += 1
_idf = {w: math.log(1 + (_N - n + 0.5) / (n + 0.5)) for w, n in _df.items()}
_tfs = [Counter(d) for d in _docs]


def bm25(query, k=10, k1=1.5, b=0.75):
    """Rank item names against a free-text query, return top-k series IDs."""
    q = tok(query)
    if not q:
        return []
    scores = []
    for i, tf in enumerate(_tfs):
        dl = len(_docs[i]) or 1
        s = sum(
            _idf.get(w, 0) * f * (k1 + 1) / (f + k1 * (1 - b + b * dl / _avgdl))
            for w in q
            if (f := tf.get(w, 0))
        )
        if s:
            scores.append((s, i))
    scores.sort(reverse=True)
    return [NAME_TO_ID[_names[i]] for _, i in scores[:k]]


# ── Load test seeds ──
with open("test_seeds.json") as src:
    seeds = json.load(src)


def gold_item_name(seed):
    """Return the official item name for a CPI-series seed, or None."""
    sid = seed["arguments"].get("series_id", "")
    if sid.startswith("CU"):
        return ID_TO_NAME[sid]
    return None


# Partition: CPI seeds (can be scored by BM25) vs non-CPI seeds (cannot).
cpi_seeds = [(s["question"], s["arguments"]["series_id"])
             for s in seeds
             if gold_item_name(s)]
non_cpi = [(s["question"], s["tool"], s["arguments"])
           for s in seeds
           if not gold_item_name(s)]


# ── Evaluate ──
def evaluate(name, queries, k_values=(1, 5, 10)):
    """Report recall@k for each question, including repeated phrasings."""
    recalls = {k: 0 for k in k_values}
    misses = []
    for query, gold in queries:
        got = bm25(query)
        for k in k_values:
            if gold in got[:k]:
                recalls[k] += 1
        if gold not in got[:5]:
            misses.append((query, gold, ID_TO_NAME.get(gold, "?")))
    n = len(queries)
    parts = [f"recall@1 {recalls[1]/n:5.1%} ({recalls[1]}/{n})"]
    for k in k_values[1:]:
        parts.append(f"@{k} {recalls[k]/n:5.1%}")
    print(f"  {name:40s} {'  '.join(parts)}   (n={n})")
    return misses


# ── Oracle: the gold item's own name ──
oracle_queries = [(ID_TO_NAME[g], g) for _, g in cpi_seeds]
# ── Raw: the user's question, no model ──
raw_queries = cpi_seeds

print(f"BM25 index: {_N} item names (US city average, NSA + labour-force)\n")
print(f"Test seeds: {len(seeds)} total — {len(cpi_seeds)} CPI, {len(non_cpi)} non-CPI "
      f"(excluded)\n")

print("CPI seeds only (BM25 can score these):")
print("  ORACLE query (the gold item's own name) — retriever ceiling:")
m_or = evaluate("oracle", oracle_queries)

print("  RAW question as query — no model, zero-effort baseline:")
m_raw = evaluate("raw question", raw_queries)

print(f"\nNon-CPI seeds excluded ({len(non_cpi)}):")
for q, tool, args in sorted(non_cpi, key=lambda x: x[1]):
    print(f"  [{tool}] {q}")

print(f"\nBM25 misses on CPI seeds (recall@5):")
for query_text, gold, item in m_raw:
    print(f"    {gold:16s} {item!r}")
    print(f"        query: {query_text!r}")
    # Show what BM25 returned instead
    got = bm25(query_text, k=5)
    for rank, sid in enumerate(got, 1):
        name = ID_TO_NAME.get(sid, "?")
        marker = " ✓" if sid == gold else ""
        print(f"        #{rank}: {sid} {name!r}{marker}")
