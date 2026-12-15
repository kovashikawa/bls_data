import pytest

from bls_data import server
from bls_data.items import canonical_names, resolve_item


@pytest.mark.parametrize("name", [
    "Non-energy", "Energy in Chicago", "Energy excluding gasoline",
    "Energy seasonally adjusted", "All items less", "Frozen",
])
def test_partial_names_never_fetch(name, monkeypatch):
    monkeypatch.setattr(server, "_get_client", lambda: pytest.fail("unexpected fetch"))
    assert resolve_item(name) is None
    for tool in (server.get_series, server.get_series_info, server.analyze_cpi_seasonality):
        result = getattr(tool, "fn", tool)(item=name)
        assert "error" in result and result["did_you_mean"]


def test_canonical_and_alias_identity():
    for sid, name in canonical_names().items():
        assert resolve_item(name) == sid
    assert resolve_item("  ENERGY ") == "CUUR0000SA0E"
    assert resolve_item("Airline fares") == "CUUR0000SETG01"
    assert resolve_item("groceries") == "CUUR0000SAF11"


def test_two_identifiers_rejected():
    sid, error = server._series(item="Energy", series_id="CUUR0000SETG01")
    assert sid is None and "error" in error

@pytest.mark.parametrize("tool", [server.get_series, server.get_series_info, server.analyze_cpi_seasonality])
def test_reject_wrong_series_even_in_later_chunk(tool, monkeypatch):
    class WrongSeries:
        def fetch(self, *args, **kwargs):
            return {"Results": {"series": [{"seriesID": sid, "data": []} for sid in
                                          ("CUUR0000SA0E", "CUUR0000SETG01")]}}

    monkeypatch.setattr(server, "_get_client", WrongSeries)
    result = getattr(tool, "fn", tool)(item="Energy")
    assert "series ID mismatch" in result.get("error", "")


def test_reject_year_outside_request(monkeypatch):
    class WrongPeriod:
        def fetch(self, *args, **kwargs):
            return {"Results": {"series": [{"seriesID": "CUUR0000SA0E", "data": [{"year": "2022"}]}]}}

    monkeypatch.setattr(server, "_get_client", WrongPeriod)
    tool = getattr(server.get_series, "fn", server.get_series)
    result = tool(item="Energy", start="2023", end="2024")
    assert "outside requested years" in result.get("error", "")
