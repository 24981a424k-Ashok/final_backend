"""Run without network, weights or provider credentials."""
from src.utils.mt_quality import alternate, select, verify_reverse, checked_choice


def check():
    src = "Heavy rain is expected in Hyderabad on Friday."
    correct = "Se esperan fuertes lluvias en Hyderabad el viernes."
    wrong = "Se espera lluvia ligera en Hyderabad el viernes."
    assert select(src, "es", [wrong]) is None
    assert select(src, "es", [wrong, correct]) == correct
    assert alternate(src, "es").startswith("Heavy rainfall")
    assert select(src, "es", [correct.replace("viernes", "martes")]) is None
    assert select(src, "es", [correct.replace(" en Hyderabad", ""), correct]) == correct
    assert select("Light rain is expected in Hyderabad on Friday.", "es", [correct, wrong]) == wrong
    assert select(src, "it", ["Pioggia leggera a Hyderabad venerd\u00ec."]) is None
    assert select(src, "nl", ["Zware regen in Hyderabad vandaag."]) is None
    assert select(src, "de", ["Starker Regen in Hyderabad am Freitag."])
    assert select(src, "fr", ["De fortes pluies sont attendues vendredi."])
    assert select("Sales did not grow.", "es", ["Las ventas crecieron."]) is None
    assert select("Sales rose 12%.", "ko", ["13%"]) is None
    assert select("Schools 25", "ja", ["\uff12\uff15"])
    assert select("The storm is over.", "en", ["", "The storm is over."]) is None
    for other in ("Light rain in Hyderabad on Friday.", "Heavy rain on Friday.",
                  "Heavy rain in Hyderabad on Sunday.", "Heavy snowfall in Hyderabad on Friday."):
        assert not verify_reverse(src, other)
    assert verify_reverse(src, "Heavy rainfall is expected on Friday in Hyderabad.")
    assert not verify_reverse("Prices fell by 10 in June.", "Prices rose by 10 in June.")
    assert not verify_reverse("The bank did not increase rates.", "The bank increased rates.")
    assert checked_choice(src, "sv", ["first", "second"], lambda _: ["Snow.", src]) == "second"
    assert checked_choice(src, "sv", ["first"], lambda _: ["Snow."]) is None
    assert select("The government", "ms", ["Pemerintah", "Kerajaan"]) == "Kerajaan"
    assert verify_reverse(src, "It is going to rain heavily in Hyderabad on Friday.")
    for back in ("It will rain lightly in Hyderabad on Friday.",
                 "It rained heavily in Hyderabad on Tuesday.",
                 "It will snow heavily in Hyderabad on Friday.",
                 "It will not rain heavily in Hyderabad on Friday."):
        assert not verify_reverse(src, back)
    assert verify_reverse("Light rain in Lima on Monday.", "It will rain lightly in Lima on Monday.")
    assert not verify_reverse("Light rain in Lima on Monday.", "It will rain heavily in Lima on Monday.")
    print("PASS candidate selection, intensity, numbers, names, weekday, negation")


if __name__ == "__main__":
    check()
