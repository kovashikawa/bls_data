# bls_data

Python toolkit for U.S. Bureau of Labor Statistics time-series data — API client,
parser, MCP server, and a fine-tuned local model that turns questions into tool
calls.

## Install

```bash
pip install -e .
pip install -e ".[dev]"     # dev dependencies
pip install -e ".[plot]"    # plotting (needed by analyze_cpi_seasonality)
```

## API key

Register at <https://www.bls.gov/developers/api_signature_v2.htm>, then add to `.env`:

```
BLS_API_KEY_0=your_key_here
BLS_API_KEY_1=another_key   # optional — any BLS_API_KEY_* is used, chosen at random
```

## Usage

### MCP server

```bash
python -m bls_data.server
```

To register with Claude Code (MCP servers start in an arbitrary working directory,
so pass the key explicitly):

```bash
claude mcp add bls -e BLS_API_KEY_0=<your_key> \
  -- /path/to/bls_data/.venv/bin/python -m bls_data.server
```

**Tools:** `get_series`, `get_series_info`, `search_series`, `list_surveys`,
`popular_series`, `analyze_cpi_seasonality`.

`get_series`, `get_series_info` and `analyze_cpi_seasonality` take an everyday
**item name**. You never need a series ID:

```python
get_series(item="groceries", start="2024")   # → CUUR0000SAF11  Food at home
get_series(item="healthcare")                # → CUUR0000SAM    Medical care
get_series(item="public transport")          # → did_you_mean: [Public transportation, …]
get_series(series_id="CUUR0000SA0")          # raw IDs still accepted
```

I resolve only complete normalized names and explicit aliases such as `groceries`.
Other inputs return suggestions or an error. `Energy in Chicago` must not fetch
national energy. Use either an ID or a name, never both. For single-series tools
I also check the returned IDs and year bounds before reporting data.

`search_series` ranks the 400 US-city-average, not-seasonally-adjusted items by
BM25 and returns names usable directly as `item=`. Pass `scope="all"` to scan the
full ~8,100-row catalog instead, including regional and seasonally-adjusted series.

### As a library

```python
from dotenv import load_dotenv; load_dotenv(".env")
from bls_data.server import get_series, search_series
from bls_data.items import resolve_item, search_items

get_series(item="Food at home", start="2023", end="2024")
resolve_item("healthcare")        # → 'CUUR0000SAM'
search_items("gasoline", limit=3) # → ranked Candidate(series_id, item_name, score)
```

Lower level, if you want the raw client:

```python
from bls_data import BLSClient
from bls_data.parser import parse_results_to_df

df = parse_results_to_df(BLSClient().fetch(["CUUR0000SA0"], start_year=2020, end_year=2024))
```

## Fine-tuned agent

A 67 MB LoRA adapter over Qwen3-1.7B that maps a natural-language question to one
tool call. Runs on Apple Silicon via MLX. Optional — the MCP server works fine
driven by any model.

Full writeup of the measurement journey (the leaks, the wrong labels, the
val-loss trap): [The Measurement Was Harder Than the Model](https://kovashikawa.github.io/ai/projects/distilling-bls-agent/).

```bash
python score.py --adapter models/bls-agent-v10 --no-base  # requires mlx-lm
python experiments_retrieval.py                          # no model needed
```

Example output:

```
"How have grocery prices moved since 2022?"  →  get_series(item="Food at home", start="2022")
"Analyze seasonality in gas prices."         →  analyze_cpi_seasonality(item="Gasoline (all types)")
```

### What I measured

I reran the included v10 adapter (seed 0, step 800) with the strict scorer and
aliases. I used MLX-LM 0.32.2 and Qwen/Qwen3-1.7B at
`70d244cc86ccca08cf5af4e1e306ecf908b1ad5e`, greedy decoding. The 43 original
questions are regression cases. Their wording was absent from training, but I
used failures to change the system, including the `healthcare` alias. This is
one checkpoint, not a new five-seed mean or an estimate for unseen users.

| Task | Adapter and resolver | Raw BM25 |
|---|---:|---:|
| Valid call with correct tool | 43/43 | Not applicable |
| Correct tool and entity | 42/43 | Not applicable |
| Correct tool and all arguments | 42/43 | Not applicable |
| First series ID correct, CPI questions only | 31/32 | 27/32 |

The expanded set includes all 43 originals. I got 62/76 complete calls right,
including only 20/33 on the added examples. The adapter picked the right tool on 76/76.
For example, the adapter mapped an explicit energy ID to Education and
communication. If you already have an ID, pass it directly to the tool.

`score.py` accepts one complete keyword call. It compares the predicted item by
resolved ID, other arguments by typed value, and checks seed targets against
the original IDs. An invalid call counts as a miss. `experiments_retrieval.py`
uses the same 32 CPI questions for ID recall, ignoring tool choice and dates.
BM25 receives the raw question without the adapter's alias table.

My earlier 94.4% and 96.7% figures used the old scorer across five training
seeds. That spread measures training variability on the same questions, not
uncertainty over new questions. I need a new, independently labeled set with
the model, aliases and scoring rules frozen to measure that.

### Before executing a generated call

The adapter produced the same `Energy` call for national energy, energy in
Chicago and energy excluding gasoline. A resolver cannot recover missing words.
For a host that automates literal US city average, unadjusted CPI requests, I
added an optional check against the original question:

```python
from bls_data.calls import validated_series_call

question = "Show me energy CPI in Chicago from 2023 to 2024."
output = 'get_series(item="Energy", start="2023", end="2024")'
assert validated_series_call(question, output) is None
```

Only dispatch the returned `(tool, arguments)` pair. On `None`, ask for
confirmation instead of using the raw output. The check recognizes a small set
of phrasings with a literal catalog name and matching dates. It does not run
inside ordinary MCP calls, which receive no original question. It approved 14
of 24 expected `get_series` cases, all correct on this reused set. I used some
of those phrasings while writing it. The table above scores **before** this check.

### Design

**Targets are item names, not series IDs.** `get_series(item="Food at home")`
keeps the ID lookup in code. A valid but unintended name can still be wrong.

**The split holds out phrasings, not concepts.** This is a lookup task — `"medical
care" → CUUR0000SAM` can only be recalled, not derived — so every concept
contributes at least one phrasing to training and the remaining phrasings are held
out. `seed_dataset.py` is concept tables: 205 seeds over 82 concepts, ≥2 phrasings
each, giving 229 / 50 / 76 rows.

**The build fails rather than producing wrong data.** It refuses to write if any
series ID is absent from the bundled catalog, any example appears in two splits,
any concept is held out entirely, or any label carries dates its question never
mentions.

**Training config that matters:** `mask_prompt: true` (the data is short-completion
— 134 prompt tokens against 19 completion, with an identical system prompt every
row; roughly 88% of token positions were prompt tokens, not necessarily 88% of loss), LoRA rank 16 across all 28 layers, cosine
schedule with warmup, 800 iterations, checkpoint selected on val accuracy.

### Running it yourself

- **Report variation across training seeds** with `train.py --seed`.
- **Score on an otherwise-idle machine.** Evaluating while a training job holds the
  GPU returns different numbers for identical weights; isolated runs are
  byte-identical.
- **`train.py` refuses to run** if `mlx_data_clean/` is older than
  `seed_dataset.py` or `build_dataset.py`.
- **MLX / Apple Silicon only.** GGUF export needs a fused model (`mlx_lm.fuse`) and
  is not wired up.

### Limitations

- **One tool call per turn, by design.** An MCP host runs the call → result → call
  loop, so the useful contract is picking the right single call. Multi-step is not
  trained.
- **35 concepts were taught.** Anything outside them depends on the resolver and
  `search_series`, not on the model.
- **The model can hallucinate an item name** that resolves to the wrong series.
  Known case: "OER" → *Education and communication*. No resolver can repair that.
- **The expander is capped at 2 rows per seed.** Beyond that it mostly emits rows
  echoing an ID already in the question, which teaches nothing.

### Next

1. **Enumerate the catalog in context** — all 400 item names fit in ~2,274 tokens,
   removing recall from the problem. Needs `max_seq_length` above 2048.
2. **Extend the alias table** from domain vocabulary, validated on val.
3. **Retrieval / two-step calling** only if the catalog outgrows the context window.

Judge anything new against both 84.4% (no model) and 94.4% (current).

## Layout

```
bls_data/
├── src/bls_data/
│   ├── client.py     # BLS API v2 — chunking, retries, key rotation
│   ├── parser.py     # JSON → pandas DataFrame
│   ├── items.py      # item name → series ID; aliases, BM25 search
│   ├── mapping.py    # human-readable aliases → series IDs
│   ├── cpi.py        # CPI series code helpers
│   ├── api_key.py    # random key rotation from .env
│   └── server.py     # FastMCP server, 6 tools
├── seed_dataset.py   # concept tables → seeds
├── build_dataset.py  # splits, validation, mlx_data_clean/
├── train.py          # MLX LoRA + checkpoint selection
├── score.py          # held-out evaluation
├── experiments_retrieval.py  # retrieval feasibility study (not in serving path)
├── models/           # current adapter only; superseded ones are deleted
├── cu_series/        # CPI master list (CSV)
├── scripts/          # CPI extraction utilities
└── tests/
```

## License

MIT
