"""Validate untrusted adapter output before passing it to a tool host."""

import ast
import re

from .items import canonical_names, resolve_item

# The model contract is narrower than the server API (no raw ID bypass).
FIELDS = {
    "get_series": {"item", "start", "end"},
    "get_series_info": {"item"},
    "analyze_cpi_seasonality": {"item", "start", "end"},
    "search_series": {"query", "limit"},
    "popular_series": {"survey"},
    "list_surveys": set(),
}


def parse_call(text: str) -> tuple[str, dict] | None:
    """Validate the entire completion, not a correct-looking substring."""
    text = text.strip()
    try:
        node = ast.parse(text, mode="eval").body
    except (SyntaxError, ValueError, RecursionError):
        return None
    if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
        return None
    name = node.func.id
    if name not in FIELDS or node.args or ast.get_source_segment(text, node) != text:
        return None
    args = {}
    for kw in node.keywords:
        if kw.arg not in FIELDS[name] or kw.arg in args or not isinstance(kw.value, ast.Constant):
            return None
        value = kw.value.value
        if kw.arg == "limit":
            if type(value) is not int or value <= 0:
                return None
        elif not isinstance(value, str) or not value.strip():
            return None
        elif kw.arg in ("start", "end") and not re.fullmatch(r"[0-9]{4}", value):
            return None
        args[kw.arg] = value
    if "item" in FIELDS[name] and "item" not in args:
        return None
    if name == "search_series" and "query" not in args:
        return None
    if "start" in args and "end" in args and args["start"] > args["end"]:
        return None
    return name, args


def validated_series_call(question: str, output: str) -> tuple[str, dict] | None:
    """Allow only explicit, literal US-average NSA CPI requests. Otherwise ask.

    This is a narrow opt-in gate for get_series, not a natural language parser.
    Never discard unmatched words or infer a missing date, location or alias.
    """
    parsed = parse_call(output)
    if not parsed or parsed[0] != "get_series":
        return None
    args = parsed[1]
    sid = resolve_item(args["item"])
    if not sid or not sid.startswith("CUUR0000"):
        return None
    name = canonical_names()[sid]
    request = re.fullmatch(
        r"(?:show me|get(?: data on)?|pull|what happened to|what(?:'s| is) the CPI for|"
        r"what have|what did|how have|how has) (?:the )?"
        rf"{re.escape(name)}(?: CPI| prices| index| inflation)?(?: done| do| moved)?"
        r"(?: since (?P<since>[0-9]{4})| from (?P<start>[0-9]{4}) to (?P<end>[0-9]{4}))?[.?!]?",
        " ".join(question.split()), flags=re.IGNORECASE,
    )
    if not request or args.get("start") != (request["since"] or request["start"]):
        return None
    if args.get("end") != request["end"]:
        return None
    return "get_series", {**args, "item": name}
