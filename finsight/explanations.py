"""The provider can prioritize approved facts. Only deterministic templates render numbers."""
import json
import os
import re
from types import MappingProxyType
from typing import Protocol


class Provider(Protocol):
    def prioritize(self, facts): ...


class Offline:
    def prioritize(self, facts):
        return list(facts)


class Gemini:
    """Explicit opt-in only. No SDK credential discovery or automatic retries."""
    def prioritize(self, facts):
        import requests
        model = os.environ["FINSIGHT_GEMINI_MODEL"]
        if not re.fullmatch("[A-Za-z0-9.-]+", model):
            raise ValueError("Invalid model")
        prompt = ("Rank these verified synthetic report facts for a human reviewer. "
                  "Return a JSON array of all input keys in priority order. No prose. "
                  + json.dumps(dict(facts)))
        with requests.Session() as client:
            client.trust_env = False
            response = client.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                headers={"x-goog-api-key": os.environ["FINSIGHT_GEMINI_KEY"]},
                json={"contents": [{"parts": [{"text": prompt}]}],
                      "generationConfig": {"responseMimeType": "application/json"}},
                allow_redirects=False, timeout=(3, 10))
            response.raise_for_status()
            return json.loads(response.json()["candidates"][0]["content"]["parts"][0]["text"])


def explain(verified_totals, provider=None):
    templates = {
        "transactions": "The warehouse contains {} transactions.",
        "exceptions": "{} reconciliation exceptions need review.",
        "absolute_paise": "Absolute settlement differences total {} paise, before netting.",
        "rejected": "{} input rows were quarantined and excluded from accepted totals.",
    }
    facts = MappingProxyType({k: int(verified_totals[k]) for k in templates})
    provider = provider or Offline()
    fallback = False
    try:
        order = provider.prioritize(facts)
        if not isinstance(order, list) or sorted(order) != sorted(templates):
            raise ValueError("Unrecognized evidence")
    except Exception:
        # No exception strings, provider output or API keys are included in reports.
        provider, fallback = Offline(), True
        order = provider.prioritize(facts)
    return dict(provider=type(provider).__name__, fallback=fallback, human_review="PENDING",
                statements=[dict(text=templates[k].format(facts[k]), evidence=f"totals.{k}") for k in order])
