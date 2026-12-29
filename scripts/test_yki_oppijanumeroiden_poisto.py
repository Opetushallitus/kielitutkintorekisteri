#!/usr/bin/env python3
"""Yksikkötestit yki_oppijanumeroiden_poisto.py:lle. Ei CI:ssä, aja käsin:

    python3 scripts/test_yki_oppijanumeroiden_poisto.py
"""

import contextlib
import io
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import yki_oppijanumeroiden_poisto as poisto  # noqa: E402

A, B, C = (f"1.2.246.562.24.{n}" for n in ("11111111111", "22222222222", "33333333333"))
DEV = "arn:aws:rds:eu-west-1:682033502734:cluster:x"
PROD = f"arn:aws:rds:eu-west-1:{poisto.TUOTANTOTILI}:cluster:x"


def kentta(arvo):
    if arvo is None:
        return {"isNull": True}
    return {"longValue": arvo} if isinstance(arvo, int) else {"stringValue": arvo}


class FakeClient:
    def __init__(self, suoritukset=(), jono=()):
        self.taulut = {poisto.SUORITUKSET_SQL: suoritukset, poisto.JONO_SQL: jono}
        self.lisatyt = []

    def execute_statement(self, sql, parameters, **_):
        oidit = parameters[0]["value"]["stringValue"].split(",")
        if sql == poisto.LISAA_SQL:
            self.lisatyt += oidit
            return {}
        return {"records": [[kentta(k) for k in rivi] for rivi in self.taulut[sql] if rivi[0] in oidit]}


def aja(client, *valitsimet, oidit=(A, B, C), cluster=DEV):
    with tempfile.TemporaryDirectory() as d:
        with open(f"{d}/oidit.txt", "w", encoding="utf-8") as f:
            f.write("\n".join(oidit))
        tuloste = io.StringIO()
        with contextlib.redirect_stderr(tuloste):
            poisto.main(
                ["--input", f"{d}/oidit.txt", "--out", f"{d}/ulos.csv", "--cluster-arn", cluster,
                 "--secret-arn", "s", *valitsimet],
                client,
            )
        csv = None
        if os.path.exists(f"{d}/ulos.csv"):
            with open(f"{d}/ulos.csv", encoding="utf-8") as f:
                csv = f.read()
        return tuloste.getvalue(), csv


SUORITUKSET = [
    (A, 1, "2015-01-01", 2, "1.2.246.562.15.1|1.2.246.562.15.2"),
    (A, 2, "2026-05-01", 1, None),
    (B, 3, "2016-01-01", 1, None),
]


class LueOiditTest(unittest.TestCase):
    def test_tyhjat_valilyonnit_bom_ja_toistot(self):
        self.assertEqual([A, B], poisto.lue_oidit([f"\ufeff{A}\r\n", "\n", f"  {B} \n", A]))

    def test_testioppijan_oppijanumero_kelpaa(self):
        testioppija = "1.2.246.562.98.11111111111"
        self.assertEqual([A, testioppija], poisto.lue_oidit([A, testioppija]))

    def test_virheellinen_rivi_keskeyttaa(self):
        for rivi in ("abc", "1.2.246.562.10.14893989377", "1.2.246.562.240.11111111111", f"{A},{B}"):
            with self.assertRaises(SystemExit) as virhe:
                poisto.lue_oidit([A, rivi])
            self.assertIn("rivi 2", str(virhe.exception))

    def test_tyhja_syote_keskeyttaa(self):
        with self.assertRaises(SystemExit):
            poisto.lue_oidit(["\n"])


class AjoTest(unittest.TestCase):
    def test_kuivaharjoitus_ei_lisaa_jonoon(self):
        client = FakeClient(SUORITUKSET)
        tuloste, csv = aja(client)
        self.assertEqual([], client.lisatyt)
        self.assertEqual(4, len(csv.splitlines()))
        self.assertIn("mitätöitäviä KOSKI-opiskeluoikeuksia: 2", tuloste)
        self.assertIn("joilla ei ole YKI-suorituksia: 1", tuloste)
        self.assertIn("2015-01-01 – 2026-05-01", tuloste)

    def test_jonoon_vain_loytyvat_jotka_eivat_odota(self):
        client = FakeClient(SUORITUKSET, [(A, None, "1: hylätty")])
        aja(client, "--lisaa-jonoon")
        self.assertEqual([B], client.lisatyt)

    def test_kasitelty_jolla_on_taas_suoritus_lisataan_uudelleen(self):
        client = FakeClient(SUORITUKSET, [(A, "2026-12-29", None), (B, None, None)])
        aja(client, "--lisaa-jonoon")
        self.assertEqual([A], client.lisatyt)

    def test_limit(self):
        client = FakeClient(SUORITUKSET)
        aja(client, "--lisaa-jonoon", "--limit", "1")
        self.assertEqual([A], client.lisatyt)

    def test_tuotanto_vaatii_vahvistuksen(self):
        client = FakeClient(SUORITUKSET)
        with self.assertRaises(SystemExit):
            aja(client, "--lisaa-jonoon", cluster=PROD)
        self.assertEqual([], client.lisatyt)
        aja(client, "--lisaa-jonoon", "--confirm-prod", cluster=PROD)
        self.assertEqual([A, B], client.lisatyt)

    def test_tila(self):
        client = FakeClient(SUORITUKSET[:1], [(A, None, "1: hylätty"), (B, "2026-12-29", None)])
        tuloste, _ = aja(client, "--tila")
        self.assertIn("käsitelty: 1", tuloste)
        self.assertIn("epäonnistunut: 1", tuloste)
        self.assertIn("1: hylätty", tuloste)
        self.assertIn("yhä listattu oppijanumero: 1", tuloste)
        self.assertEqual([], client.lisatyt)

    def test_erissa(self):
        oidit = [f"1.2.246.562.24.{n}" for n in range(poisto.ERAKOKO + 1)]
        client = FakeClient([(oid, i, "2015-01-01", 1, None) for i, oid in enumerate(oidit)])
        aja(client, "--lisaa-jonoon", oidit=oidit)
        self.assertEqual(oidit, client.lisatyt)


if __name__ == "__main__":
    unittest.main()
