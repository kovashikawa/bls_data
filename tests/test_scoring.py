import json
from pathlib import Path

import pytest

import score
from bls_data.calls import validated_series_call
from build_dataset import render_call


@pytest.mark.parametrize("output", [
    'get_series("Airline fares", item="Energy")',
    'get_series(item="Energy")\nget_series(item="Airline fares")',
    'get_series(item="Airline fares", item="Energy")',
    'get_series(item="Energy") # ignore this',
    'answer: get_series(item="Energy")',
    'get_series(**{"item": "Energy"})',
    'get_series(item="Energy", start=2020)',
    'get_series(item="Energy", bogus="value")',
    'unknown(item="Energy")',
])
def test_require_one_complete_keyword_call(output):
    assert score.parse_call(output) is None


def test_parentheses_inside_string_are_data():
    assert score.parse_call('search_series(query="rice (bulk", limit=2)') == (
        "search_series", {"query": "rice (bulk", "limit": 2}
    )

def test_gold_is_independent_of_runtime_resolver(monkeypatch):
    from bls_data import items

    monkeypatch.setattr(items, "resolve_item", lambda _: "CUUR0000SETG01")
    natural = score.load_seed_set()
    expanded = score.load_jsonl_set()
    for dataset in (natural, expanded):
        energy = next(row for row in dataset if row[2].get("item") == "Energy")
        out = render_call({"tool": energy[1], "arguments": energy[2]})
        assert score.score([out], [energy], "wrong resolver")["exact"] == 0


def test_no_silent_drops(tmp_path):
    bad = tmp_path / "bad.jsonl"
    bad.write_text(json.dumps({"messages": [{}, {"content": "Question"}, {"content": "broken"}]}))
    with pytest.raises(ValueError):
        score.load_jsonl_set(bad, exclude_train_dupes=False)
    with pytest.raises(ValueError):
        score.score([], score.load_seed_set(), "missing predictions")


def test_expected_call_scores_and_wrong_dates_fail():
    seeds = json.loads(Path("test_seeds.json").read_text())
    gold = score.load_seed_set()
    assert len(gold) == len(seeds)
    assert score.score([render_call(s) for s in seeds], gold, "gold")["exact"] == 1
    case = [("Energy since 2020?", "get_series", {"item": "Energy", "start": "2020"})]
    for item in ["Non-energy", "Airline fares", "Energy in Chicago", "Energy excluding gasoline"]:
        result = score.score([f'get_series(item="{item}", start="2020")'], case, "wrong item")
        assert result["tool"] == 1 and result["entity"] == result["exact"] == 0
    result = score.score(['get_series(item="Energy", start="2021")'], case, "date")
    assert result["entity"] == 1 and result["exact"] == 0

def test_cpi_retrieval_counts_only_the_id_not_tool_or_dates():
    cases = [
        ("Energy?", "get_series", {"item": "Energy"}),
        ("Airfares?", "get_series", {"item": "Airline fares"}),
        ("List surveys", "list_surveys", {}),
        ("Earnings?", "get_series", {"item": "Average Hourly Earnings"}),
    ]
    outputs = ['get_series_info(item="Energy")', 'list_surveys()', 'list_surveys()',
               'get_series(item="Average Hourly Earnings")']
    results = score.score(outputs, cases, "retrieval")
    assert results.get("cpi_top1") == (1, 2)

def test_retrieval_report_keeps_non_cpi_out_of_denominator(capsys):
    import runpy

    runpy.run_path("experiments_retrieval.py")
    report = capsys.readouterr().out
    assert "27/32" in report and "62.8%" not in report

@pytest.mark.parametrize("question", [
    "Show me energy CPI in Chicago from 2023 to 2024.",
    "Show me energy prices excluding gasoline from 2023 to 2024.",
    "Show me non-energy CPI from 2023 to 2024.",
    "Show me energy CPI from 2020 to 2024.",
    "Show me airline fares from 2023 to 2024.",
    "Show me energy and food from 2023 to 2024.",
    "Show me seasonally adjusted energy CPI from 2023 to 2024.",
])
def test_model_cannot_drop_qualifiers(question):
    output = 'get_series(item="Energy", start="2023", end="2024")'
    assert validated_series_call(question, output) is None


def test_explicit_cpi_and_dates_can_pass():
    output = 'get_series(item="Energy", start="2023", end="2024")'
    assert validated_series_call("Show me energy CPI from 2023 to 2024.", output) == (
        "get_series", {"item": "Energy", "start": "2023", "end": "2024"}
    )
    assert validated_series_call("What happened to airline fares from 2023 to 2024?",
                                 output.replace("Energy", "Airline fares")) is not None
    assert validated_series_call("Get energy since 2023.", output) is None
    assert validated_series_call("Show me energy CPI.", "get_series(item='Energy') extra") is None
    assert validated_series_call("What did OER do between 2019 and 2024?",
                                 'get_series(item="Education and communication")') is None


@pytest.mark.parametrize(("question", "item", "dates"), [
    ("What's the CPI for food at home since 2021?", "Food at home", {"start": "2021"}),
    ("What have electricity prices done from 2020 to 2025?", "Electricity", {"start": "2020", "end": "2025"}),
    ("Pull the used cars and trucks index.", "Used cars and trucks", {}),
    ("Show me services inflation since 2021.", "Services", {"start": "2021"}),
])
def test_literal_item_with_common_request_phrasing(question, item, dates):
    args = {"item": item, **dates}
    call = render_call({"tool": "get_series", "arguments": args})
    assert validated_series_call(question, call) == ("get_series", args)

def test_gate_counts_abstention_and_wrong_approval_separately():
    cases = [
        ("Show me energy CPI.", "get_series", {"item": "Energy"}),
        ("Show me energy in Chicago.", "get_series", {"item": "Energy"}),
        ("Show me energy CPI.", "get_series_info", {"item": "Energy"}),
    ]
    result = score.score(['get_series(item="Energy")'] * len(cases), cases, "gate")
    assert result.get("gate") == (1, 2, 2)  # correct approvals, all approvals, expected fetches
