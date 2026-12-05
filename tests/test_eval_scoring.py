import pytest

from evals.scoring import Number, extract_numbers, missing, text


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        ("Le CA est de 810 172,19 €.", 810172.19),
        ("Revenue: 810,172.19 EUR", 810172.19),
        ("total = 810172.19", 810172.19),
        ("soit 1.234.567 commandes", 1234567),
        ("panier moyen : 2 978,32 €", 2978.32),
        ("Il y a 3002 commandes.", 3002),
        ("Il y a 3 002 commandes.", 3002),
        ("15 tests passent, 2 échouent", 15),
    ],
)
def test_extract_numbers_reads_french_and_english_formats(answer, expected):
    assert any(abs(n - expected) < 1e-6 for n in extract_numbers(answer))


def test_number_tolerates_rounding_but_not_wrong_values():
    assert Number(5524780.12).found_in("environ 5 524 780 €")
    assert Number(5524780.12).found_in("5,52 M€") is False  # units are not interpreted
    assert not Number(810172.19).found_in("1 349 845,06 €")


def test_text_ignores_case_and_accents():
    assert text("Algérie").found_in("le pays est l'ALGERIE")
    assert text("octobre", "october", "2025-10").found_in("Best month: October 2025")
    assert not text("Sénégal").found_in("Algérie")


def test_missing_lists_unmet_expectations():
    expectations = [Number(9999), text("stg_customers")]
    assert missing("Le client 9999 n'existe pas dans stg_customers.", expectations) == []
    assert missing("Le client 42 n'existe pas.", expectations) == expectations
