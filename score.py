"""Score one complete tool call per question. Use val for checkpoint selection.

The original test split is now a regression set, not a blind estimate of accuracy.
"""

import argparse
import json
from pathlib import Path

from bls_data import items
from bls_data.calls import parse_call, validated_series_call
from build_dataset import SYSTEM_PROMPT, render_call

MODEL = "Qwen/Qwen3-1.7B"


def _gold_ids():
    # Use official names only, never the runtime resolver or its alias table.
    names = items.canonical_names()
    ids = {name: sid for sid, name in names.items()}
    if len(ids) != len(names):
        raise ValueError("ambiguous canonical item name")
    return ids


def load_seed_set(path="test_seeds.json"):
    """Check that rendered targets still name the IDs in the original labels."""
    ids = _gold_ids()
    out = []
    for seed in json.loads(Path(path).read_text()):
        parsed = parse_call(render_call(seed))
        if not parsed:
            raise ValueError(f"invalid target: {seed!r}")
        tool, args = parsed
        raw = args.copy()
        if "item" in raw:
            raw["series_id"] = ids[raw.pop("item")]
        if tool != seed["tool"] or raw != seed["arguments"]:
            raise ValueError(f"target differs from original label: {seed!r}")
        out.append((seed["question"], tool, args))
    return out


def _qa(row):
    """(question, gold call) from a chat-format row."""
    m = row["messages"]
    return m[1]["content"], m[2]["content"]


def load_jsonl_set(path="test_clean.jsonl", exclude_train_dupes=True):
    rows = [_qa(json.loads(line)) for line in Path(path).read_text().splitlines()]
    if exclude_train_dupes:
        train = {_qa(json.loads(line)) for line in Path("train_clean.jsonl").read_text().splitlines()}
        rows = [r for r in rows if r not in train]
    out = []
    for q, gold in rows:
        parsed = parse_call(gold)
        if not parsed:
            raise ValueError(f"invalid gold call for {q!r}: {gold!r}")
        out.append((q, *parsed))
    return out


def build_prompt(tokenizer, question):
    """Build the inference prompt with the tokenizer's own chat template.

    Must match training byte-for-byte. Training rows are chat-format, so mlx_lm
    renders them with this same template — which for Qwen3 appends an empty
    `<think></think>` block to the assistant turn. enable_thinking=False
    reproduces that, so generation starts exactly where the training target did.
    """
    msgs = [{"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": question}]
    try:
        return tokenizer.apply_chat_template(
            msgs, tokenize=False, add_generation_prompt=True, enable_thinking=False)
    except TypeError:  # tokenizer without the Qwen3 thinking switch
        return tokenizer.apply_chat_template(
            msgs, tokenize=False, add_generation_prompt=True)


def run(model, tokenizer, questions, max_tokens=64):
    from mlx_lm import generate
    from mlx_lm.sample_utils import make_sampler

    sampler = make_sampler(temp=0.0)
    return [
        generate(model, tokenizer, prompt=build_prompt(tokenizer, q),
                 max_tokens=max_tokens, sampler=sampler, verbose=False)
        for q in questions
    ]


KEY_ARG = {"get_series": "item", "get_series_info": "item",
           "analyze_cpi_seasonality": "item", "search_series": "query",
           "popular_series": "survey", "list_surveys": None}


def score(outputs, gold, label):
    """Score tool, entity and typed arguments against independent catalog labels."""
    n = len(gold)
    if not n or len(outputs) != n:
        raise ValueError("expected exactly one prediction per question and nonempty gold")
    ids = _gold_ids()
    tool_ok = entity_ok = exact = 0
    cpi_hits = cpi_total = 0
    approved = correct_approvals = 0
    fetches = sum(tool == "get_series" for _, tool, _ in gold)
    failures = []
    for out, (q, gt_tool, gt_args) in zip(outputs, gold, strict=True):
        sid = ids[gt_args["item"]] if "item" in gt_args else None
        is_cpi = sid is not None and sid.startswith("CU")
        cpi_total += is_cpi
        parsed = parse_call(out)
        if parsed is None:
            failures.append((q, gt_tool, gt_args, out.strip()[:80], "unparseable"))
            continue
        pt, pa = parsed
        t_ok = pt == gt_tool
        k = KEY_ARG.get(gt_tool)
        expected, predicted = gt_args.copy(), pa.copy()
        if "item" in expected:
            expected["item"] = sid
        if "item" in predicted:
            predicted["item"] = items.resolve_item(predicted["item"])
        cpi_hits += is_cpi and predicted.get("item") == sid
        e_ok = t_ok and (k is None or predicted.get(k) == expected.get(k))
        a_ok = t_ok and predicted == expected
        tool_ok += t_ok
        entity_ok += e_ok
        exact += a_ok
        if pt == "get_series" and validated_series_call(q, out):
            approved += 1
            correct_approvals += a_ok
        if not a_ok:
            call = f"{pt}({', '.join(f'{k2}={v!r}' for k2, v in pa.items())})"
            why = "wrong tool" if not t_ok else ("wrong entity" if not e_ok else "wrong arguments")
            failures.append((q, gt_tool, gt_args, call, why))
    return {"label": label, "n": n, "tool": tool_ok / n, "entity": entity_ok / n,
            "exact": exact / n, "cpi_top1": (cpi_hits, cpi_total),
            "gate": (correct_approvals, approved, fetches), "failures": failures}


def report(r):
    print(f"\n{r['label']}  (n={r['n']})")
    print(f"  tool accuracy  : {r['tool']:.1%}  ({round(r['tool']*r['n'])}/{r['n']})")
    print(f"  entity accuracy: {r['entity']:.1%}  ({round(r['entity']*r['n'])}/{r['n']})")
    print(f"  exact match    : {r['exact']:.1%}  ({round(r['exact']*r['n'])}/{r['n']})")
    hits, total = r["cpi_top1"]
    if total:
        print(f"  CPI ID recall@1: {hits/total:.1%}  ({hits}/{total}, ignoring tool and dates)")
    correct, approved, fetches = r["gate"]
    print(f"  optional gate  : {correct} correct of {approved} approved; {fetches} expected get_series")
    if r["failures"]:
        print(f"  failures ({len(r['failures'])}):")
        for q, gtt, gta, got, why in r["failures"]:
            want = f"{gtt}({', '.join(f'{k}={v!r}' for k, v in gta.items())})"
            print(f"    [{why}] {q}")
            print(f"        want: {want}")
            print(f"        got : {got}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--adapter", default="models/bls-agent-v10")
    p.add_argument("--compare", help="second adapter to score alongside")
    p.add_argument("--base-only", action="store_true")
    p.add_argument("--no-base", action="store_true",
                   help="skip the base-model run (for checkpoint sweeps, where it "
                        "would be re-scored identically for every checkpoint)")
    p.add_argument("--split", choices=["test", "val"], default="test",
                   help="which split to score. Use 'val' to CHOOSE a checkpoint; "
                        "picking one by test accuracy is selection on the test set "
                        "and inflates the reported number.")
    a = p.parse_args()

    from mlx_lm import load

    seeds_path = "test_seeds.json" if a.split == "test" else "val_seeds.json"
    rows_path = "test_clean.jsonl" if a.split == "test" else "val_clean.jsonl"
    seed_set = load_seed_set(seeds_path)
    clean_set = load_jsonl_set(rows_path)
    print(f"Eval sets [{a.split}]: {len(seed_set)} natural held-out seeds | "
          f"{len(clean_set)} expanded rows (train-duplicates removed)")

    targets = [] if a.base_only else [("fine-tuned " + Path(a.adapter).name, a.adapter)]
    if a.compare:
        targets.append(("fine-tuned " + Path(a.compare).name, a.compare))
    if not a.no_base:
        targets.append(("base Qwen3-1.7B", None))

    for label, adapter in targets:
        model, tok = load(MODEL, adapter_path=adapter) if adapter else load(MODEL)
        for name, data in [(f"{a.split} seeds", seed_set), (f"{a.split} expanded", clean_set)]:
            qs = [q for q, _, _ in data]
            report(score(run(model, tok, qs), data, f"{label} — {name}"))


if __name__ == "__main__":
    main()
