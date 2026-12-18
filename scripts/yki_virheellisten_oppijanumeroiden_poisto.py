#!/usr/bin/env python3
"""Poistaa YKI-suorituksilta virheelliset oppijanumerot ja mitätöi niiden
KOSKI-opiskeluoikeudet.

Lukee yki_historia_oppijanumerotarkistus.py:n tulostiedoston (sarakkeet
solki_id, suorittajan_oid ja syy) ja kutsuu jokaiselle (solki_id,
oppijanumero)-parille kitun reittiä POST /yki/api/virheellinen-oppijanumero.
Kitu
  1. mitätöi KOSKI-järjestelmästä opiskeluoikeuden, jonka se on lähettänyt
     suoritukselle tällä oppijanumerolla (jos sellainen on), ja
  2. poistaa oppijanumeron suorituksen jokaiselta versiolta, jolla se on.
Ilman oppijanumeroa suoritusta ei lähetetä KOSKI-järjestelmään eikä
ilmoittautumisjärjestelmään. Oikean oppijanumeron tuo Solkin seuraava lähetys.

Oletuksena ajo on KUIVAHARJOITUS: kitu kertoo, mitä tekisi, mutta ei kutsu
KOSKI-järjestelmää eikä muuta mitään. Muutokset tehdään vain valitsimella
--toteuta, ja tuotannossa lisäksi --confirm-prod.

Reitti on suljettu muilta kuin asetuksen
kitu.yki.virheellinenOppijanumero.sallitutKutsujat OAuth2-asiakkailta
(tuotannossa YKI-historiamigraation asiakas).

Käyttö CloudShellissa (ks. scripts/yki-historia-migration.md):

    export KITU_CLIENT_ID=... KITU_CLIENT_SECRET=...
    # Kuivaharjoitus kaikille riveille, raportti tiedostoon
    python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \\
        --input oppijanumerotarkistus.csv --out poisto-kuiva.jsonl
    # Muutos viidelle ensimmäiselle, sitten kaikille (jatkaa raportista)
    python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \\
        --input oppijanumerotarkistus.csv --out poisto.jsonl \\
        --toteuta --confirm-prod --limit 5
    python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \\
        --input oppijanumerotarkistus.csv --out poisto.jsonl \\
        --toteuta --confirm-prod

Yksittäisen suorituksen voi käsitellä ilman tarkistuksen tulosta antamalla
oppijanumeron ja suorituksen Solki-tunnisteen (toistettava):

    python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \\
        --oppijanumero 1.2.246.562.24.12345678901 --solki-id 123456 --out kasin.jsonl

Valitsimen --input kanssa --oppijanumero rajaa tuloksesta tämän oppijanumeron rivit.

Rivejä voi rajata syyn mukaan (--syy NIMET_ERI --syy EI_ONR:ssa): rivi otetaan
mukaan, jos yksikin sen syistä on annettujen joukossa.

Raportti on JSONL, yksi rivi kutsua kohden, eikä siinä ole nimiä eikä
henkilötunnuksia. Toteuttava ajo ohittaa parit, jotka raportissa on jo merkitty
onnistuneiksi, joten keskeytyneen ajon voi ajaa uudelleen samalla --out-tiedostolla.
"""

import argparse
import collections
import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ENV_PRESETS = {
    "dev": (
        "https://virkailija.untuvaopintopolku.fi/kielitutkinnot",
        "https://dev.otuva.opintopolku.fi/kayttooikeus-service/oauth2/token",
    ),
    "test": (
        "https://virkailija.testiopintopolku.fi/kielitutkinnot",
        "https://qa.otuva.opintopolku.fi/kayttooikeus-service/oauth2/token",
    ),
    "prod": (
        "https://virkailija.opintopolku.fi/kielitutkinnot",
        "https://prod.otuva.opintopolku.fi/kayttooikeus-service/oauth2/token",
    ),
}

REITTI = "/yki/api/virheellinen-oppijanumero"
OID = re.compile(r"1\.2\.246\.562\.24\.\d+")
UUDELLEENYRITYKSET = 3


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def kasin_annetut_parit(oppijanumero, solki_idt):
    parit = [(solki_id, oppijanumero, "KASIN") for solki_id in dict.fromkeys(solki_idt)]
    return parit, collections.Counter()


def rajaa_oppijanumeroon(parit, ohitettu, oppijanumero):
    rajatut = [pari for pari in parit if pari[1] == oppijanumero]
    if len(rajatut) < len(parit):
        ohitettu["muu oppijanumero"] += len(parit) - len(rajatut)
    return rajatut


def lue_parit(polku, syyt):
    parit = []
    nahdyt = set()
    ohitettu = collections.Counter()
    with open(polku, newline="", encoding="utf-8") as f:
        lukija = csv.DictReader(f)
        puuttuvat = {"solki_id", "suorittajan_oid", "syy"} - set(lukija.fieldnames or [])
        if puuttuvat:
            raise SystemExit(f"VIRHE: syötteestä puuttuu sarakkeita: {', '.join(sorted(puuttuvat))}")
        for rivi in lukija:
            solki_id = (rivi["solki_id"] or "").strip()
            oid = (rivi["suorittajan_oid"] or "").strip()
            rivin_syyt = {s for s in (rivi["syy"] or "").split(";") if s}
            if not solki_id or not oid:
                ohitettu["tunniste puuttuu"] += 1
                continue
            if not solki_id.isdigit():
                ohitettu["solki_id ei ole numero"] += 1
                continue
            if syyt and not (rivin_syyt & syyt):
                ohitettu["syy rajattu pois"] += 1
                continue
            avain = (int(solki_id), oid)
            if avain in nahdyt:
                ohitettu["sama pari toistamiseen"] += 1
                continue
            nahdyt.add(avain)
            parit.append((avain[0], avain[1], ";".join(sorted(rivin_syyt))))
    return parit, ohitettu


def onnistuneet(polku):
    tehdyt = set()
    if not os.path.exists(polku):
        return tehdyt
    with open(polku, encoding="utf-8") as f:
        for rivi in f:
            rivi = rivi.strip()
            if not rivi:
                continue
            try:
                tietue = json.loads(rivi)
            except json.JSONDecodeError:
                continue
            if tietue.get("tila") == "ok" and tietue.get("kuivaharjoitus") is False:
                tehdyt.add((tietue["solki_id"], tietue["oppijanumero"]))
    return tehdyt


def hae_token(token_url, client_id, client_secret):
    data = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    }).encode()
    pyynto = urllib.request.Request(
        token_url, data=data, headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        with urllib.request.urlopen(pyynto, timeout=30) as r:
            return json.load(r)["access_token"]
    except urllib.error.HTTPError as e:
        raise SystemExit(f"VIRHE: token-pyyntö epäonnistui ({e.code}): {e.read().decode(errors='replace')[:300]}")


class Kitu:
    def __init__(self, host, token_url, client_id, client_secret):
        self.url = host.rstrip("/") + REITTI
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.token = hae_token(token_url, client_id, client_secret)

    def poista(self, solki_id, oppijanumero, kuivaharjoitus):
        runko = json.dumps({
            "solkiId": solki_id, "oppijanumero": oppijanumero, "kuivaharjoitus": kuivaharjoitus,
        }).encode()
        token_uusittu = False
        yritys = 0
        while True:
            pyynto = urllib.request.Request(
                self.url, data=runko, method="POST",
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
            try:
                with urllib.request.urlopen(pyynto, timeout=120) as r:
                    return r.status, json.load(r)
            except urllib.error.HTTPError as e:
                teksti = e.read().decode(errors="replace")
                if e.code == 401 and not token_uusittu:
                    token_uusittu = True
                    self.token = hae_token(self.token_url, self.client_id, self.client_secret)
                    continue
                if e.code >= 500 and e.code != 502 and yritys < UUDELLEENYRITYKSET:
                    yritys += 1
                    log(f"  {e.code}, yritetään uudelleen ({yritys}/{UUDELLEENYRITYKSET})")
                    time.sleep(2 ** yritys)
                    continue
                try:
                    return e.code, json.loads(teksti)
                except json.JSONDecodeError:
                    return e.code, {"errors": [teksti[:500]]}
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if yritys < UUDELLEENYRITYKSET:
                    yritys += 1
                    log(f"  yhteysvirhe ({e}), yritetään uudelleen ({yritys}/{UUDELLEENYRITYKSET})")
                    time.sleep(2 ** yritys)
                    continue
                raise SystemExit(f"VIRHE: kitu ei vastaa: {e}")


TILAT = {200: "ok", 400: "virheellinen_pyynto", 404: "ei_loydy", 422: "ei_muunnettavissa", 502: "koski_hylkasi"}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", help="yki_historia_oppijanumerotarkistus.py:n tulos-CSV")
    p.add_argument("--oppijanumero", help="käsittele tämä oppijanumero: --solki-id:n kanssa ilman syötettä, "
                                          "--input:n kanssa rajaa tuloksen tähän oppijanumeroon")
    p.add_argument("--solki-id", type=int, action="append", default=[],
                   help="suorituksen Solki-tunniste käsin annetulle oppijanumerolle (toistettava)")
    p.add_argument("--out", default="virheellisten-oppijanumeroiden-poisto.jsonl", help="JSONL-raportti")
    p.add_argument("--syy", action="append", default=[], help="käsittele vain rivit, joilla on tämä syy (toistettava)")
    p.add_argument("--env", choices=sorted(ENV_PRESETS), help="kohdeympäristö")
    p.add_argument("--host", help="kitun osoite, esim. https://virkailija.opintopolku.fi/kielitutkinnot")
    p.add_argument("--token-url", help="Otuvan OAuth2-token-osoite")
    p.add_argument("--client-id", default=os.environ.get("KITU_CLIENT_ID"))
    p.add_argument("--client-secret", default=os.environ.get("KITU_CLIENT_SECRET"))
    p.add_argument("--toteuta", action="store_true", help="tee muutokset; oletuksena kuivaharjoitus")
    p.add_argument("--confirm-prod", action="store_true", help="vaaditaan --toteuta-ajoon tuotannossa")
    p.add_argument("--limit", type=int, help="käsittele enintään N paria")
    p.add_argument("--sleep", type=float, default=0.0, help="tauko kutsujen välillä sekunteina")
    p.add_argument("--dry-run", action="store_true", help="lue vain syöte ja tulosta määrät, ei verkkokutsuja")
    args = p.parse_args()

    if args.solki_id and not args.oppijanumero:
        p.error("--solki-id vaatii valitsimen --oppijanumero")
    if args.solki_id and args.input:
        p.error("anna joko --input tai --oppijanumero ja --solki-id, ei molempia")
    if args.oppijanumero and not args.input and not args.solki_id:
        p.error("--oppijanumero tarvitsee joko suorituksen tunnisteen (--solki-id) tai syötteen (--input)")
    if not args.input and not args.solki_id:
        p.error("anna --input tai --oppijanumero ja --solki-id")
    if args.oppijanumero and not OID.fullmatch(args.oppijanumero.strip()):
        p.error(f"virheellinen oppijanumero: {args.oppijanumero}")

    if args.input:
        parit, ohitettu = lue_parit(args.input, set(args.syy))
        if args.oppijanumero:
            parit = rajaa_oppijanumeroon(parit, ohitettu, args.oppijanumero.strip())
    else:
        parit, ohitettu = kasin_annetut_parit(args.oppijanumero.strip(), args.solki_id)
    log(f"syötteestä {len(parit)} (solki_id, oppijanumero)-paria")
    for syy, maara in sorted(ohitettu.items()):
        log(f"  ohitettu: {syy}: {maara}")
    syyt = collections.Counter(syy for _, _, syy in parit)
    for syy, maara in syyt.most_common():
        log(f"  syy {syy or '(tyhjä)'}: {maara}")

    if args.dry_run:
        return

    host, token_url = args.host, args.token_url
    if args.env:
        preset_host, preset_token = ENV_PRESETS[args.env]
        host = host or preset_host
        token_url = token_url or preset_token
    if not host or not token_url:
        p.error("tarvitaan --env tai --host ja --token-url")
    if not args.client_id or not args.client_secret:
        p.error("tarvitaan --client-id ja --client-secret (tai KITU_CLIENT_ID ja KITU_CLIENT_SECRET)")
    tuotanto = "opintopolku.fi" in host and "untuva" not in host and "testi" not in host
    if args.toteuta and tuotanto and not args.confirm_prod:
        p.error("tuotannossa --toteuta vaatii myös valitsimen --confirm-prod")

    kuivaharjoitus = not args.toteuta
    log(f"kohde {host}, {'KUIVAHARJOITUS' if kuivaharjoitus else 'MUUTOKSET TEHDÄÄN'}")

    tehdyt = onnistuneet(args.out) if args.toteuta else set()
    if tehdyt:
        log(f"jatketaan: {len(tehdyt)} paria on jo raportissa onnistuneena, ne ohitetaan")
    jono = [pari for pari in parit if (pari[0], pari[1]) not in tehdyt]
    if args.limit is not None:
        jono = jono[: args.limit]

    kitu = Kitu(host, token_url, args.client_id, args.client_secret)
    tulokset = collections.Counter()
    mitatoitavia = 0
    with open(args.out, "a", encoding="utf-8") as raportti:
        for i, (solki_id, oppijanumero, syy) in enumerate(jono, 1):
            status, vastaus = kitu.poista(solki_id, oppijanumero, kuivaharjoitus)
            if status == 403:
                raise SystemExit(
                    "VIRHE: 403. Asiakkaan OAuth2-tokenin subject ei ole asetuksessa "
                    "kitu.yki.virheellinenOppijanumero.sallitutKutsujat tässä ympäristössä."
                )
            tila = TILAT.get(status, f"http_{status}")
            tietue = {
                "solki_id": solki_id,
                "oppijanumero": oppijanumero,
                "syy": syy,
                "kuivaharjoitus": kuivaharjoitus,
                "tila": tila,
                "status": status,
            }
            if status == 200:
                tietue["versioita"] = vastaus.get("versioita")
                tietue["mitatoity_opiskeluoikeus"] = vastaus.get("mitatoityOpiskeluoikeus")
                if tietue["mitatoity_opiskeluoikeus"]:
                    mitatoitavia += 1
            else:
                tietue["virheet"] = vastaus.get("errors")
            raportti.write(json.dumps(tietue, ensure_ascii=False) + "\n")
            raportti.flush()
            tulokset[tila] += 1
            if status != 200:
                log(f"  solki_id={solki_id}: {tila} {tietue['virheet']}")
            if i % 50 == 0:
                log(f"  {i}/{len(jono)} käsitelty")
            if args.sleep:
                time.sleep(args.sleep)

    log("yhteenveto:")
    log(f"  kutsuttu: {len(jono)}")
    for tila, maara in sorted(tulokset.items()):
        log(f"  {tila}: {maara}")
    log(f"  KOSKI-opiskeluoikeuksia {'mitätöitäisiin' if kuivaharjoitus else 'mitätöity'}: {mitatoitavia}")
    log(f"  raportti: {args.out}")
    if any(tila != "ok" for tila in tulokset):
        sys.exit(2)


if __name__ == "__main__":
    main()
