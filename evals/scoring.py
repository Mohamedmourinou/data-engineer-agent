"""Grade a free-text answer against expected values.

The agent answers in prose ("Le CA est de 810 172,19 €"), so the checks look for the
expected numbers and words in the text, whatever the number format or accents.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

_NUMBER_RE = re.compile(r"-?\d[\d\s  '.,]*\d|-?\d")


def normalize_text(text: str) -> str:
    """Lowercase, without accents, so 'Algérie' matches 'algerie'."""
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(c for c in decomposed if not unicodedata.combining(c)).lower()


def _parse_number(token: str) -> float | None:
    token = re.sub(r"[\s  ']", "", token)
    if "," in token and "." in token:
        # The last separator is the decimal one: 1,234.56 or 1.234,56.
        if token.rfind(",") > token.rfind("."):
            token = token.replace(".", "").replace(",", ".")
        else:
            token = token.replace(",", "")
    elif token.count(",") == 1 and len(token.split(",")[1]) != 3:
        token = token.replace(",", ".")  # French decimal comma: 810172,19
    elif token.count(".") == 1 and len(token.split(".")[1]) == 3 and token.count(",") == 0:
        pass  # 1.234 stays ambiguous: read as a decimal, like Python
    else:
        token = token.replace(",", "")
        if token.count(".") > 1:
            token = token.replace(".", "")  # 1.234.567
    try:
        return float(token)
    except ValueError:
        return None


def extract_numbers(text: str) -> list[float]:
    """Every number written in the text, in any common format (FR or EN)."""
    numbers = []
    for match in _NUMBER_RE.finditer(text):
        token = match.group(0).rstrip(".,")
        # A sentence can glue a number to punctuation ("3002." / "15, 2 échecs"):
        # also try each space-separated part on its own.
        candidates = {token, *re.split(r"[\s  ]+", token)}
        for candidate in candidates:
            value = _parse_number(candidate.strip(".,"))
            if value is not None:
                numbers.append(value)
    return numbers


@dataclass(frozen=True)
class Number:
    """The answer must contain this number (relative tolerance, for rounding)."""

    value: float
    rel_tol: float = 0.005

    def found_in(self, answer: str) -> bool:
        tol = max(abs(self.value) * self.rel_tol, 0.01)
        return any(abs(n - self.value) <= tol for n in extract_numbers(answer))

    def __str__(self) -> str:
        return f"{self.value:g}"


@dataclass(frozen=True)
class Text:
    """The answer must contain one of these words (case and accents ignored)."""

    options: tuple[str, ...]

    def found_in(self, answer: str) -> bool:
        haystack = normalize_text(answer)
        return any(normalize_text(option) in haystack for option in self.options)

    def __str__(self) -> str:
        return " | ".join(self.options)


def text(*options: str) -> Text:
    return Text(tuple(options))


Expectation = Number | Text


def missing(answer: str, expectations: list[Expectation]) -> list[Expectation]:
    """Expectations the answer does not satisfy (empty list = correct answer)."""
    return [e for e in expectations if not e.found_in(answer)]
