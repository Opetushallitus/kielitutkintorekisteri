#!/usr/bin/env python3
"""Tarkistaa YKI-historiaviennin oppijanumerot oppijanumerorekisteriä vasten.

Jokaisen viennin rivin oppijanumero (suorittajan_oid) haetaan ONR:stä eräkutsulla
POST henkilo/masterHenkilosByOidList, ja viennin nimiä verrataan ONR:n nimiin.
Tulokseen kirjoitetaan vain rivit, joiden nimet eivät vastaa toisiaan tai joiden
oppijanumeroa ONR ei tunne.
Rivit, joilla ei ole yhtään arvosanaa (as_ty … as_yl kaikki tyhjiä), ohitetaan.

Rivikohtaisen tuloksen (--out) lisäksi kirjoitetaan koonti
(--koonti, oletuksena <out>-koonti.csv): yksi rivi kutakin oppijanumeron ja viennin
etu- ja sukunimen yhdistelmää kohden (kirjainkoko ja ylimääräiset välilyönnit eivät
erota), ja tutkintopäivät, solki_id:t, syyt ja lähdetiedostot koottuna ;-eroteltuina.

Aja AWS CloudShellissä prod-tilillä (515966535475, eu-west-1): vienti sisältää
henkilötietoja eikä se eikä tulostiedosto saa poistua AWS:stä. Myös tuloksessa ja
koonnissa on henkilötunnukset ja sukupuoli sekä viennistä (dump_) että ONR:stä (onr_).
ONR:n sukupuolikoodit 1 ja 2 kirjoitetaan viennin muodossa M ja N. Sukupuolen ero ei
yksinään nosta riviä tulokseen.

Tunnistautuminen on kitun oma ONR-identiteetti (client koto-rekisteri), jonka
salaisuus luetaan Secrets Managerista (palvelukayttaja-oauth-password). Sillä on
OPPIJANUMEROREKISTERI_REKISTERINPITAJA_READ OPH:n juuriorganisaatiossa, jota
eräkutsu vaatii.

    aws s3 ls s3://kitu-yki-historia-upload-prod/
    python3 yki_historia_oppijanumerotarkistus.py --env prod --limit 20 \\
        --source s3://kitu-yki-historia-upload-prod/<avain>.csv --out smoke.csv
    python3 yki_historia_oppijanumerotarkistus.py --env prod \\
        --source s3://kitu-yki-historia-upload-prod/<avain1>.csv \\
        --source s3://kitu-yki-historia-upload-prod/<avain2>.csv \\
        --out oppijanumerotarkistus.csv

Vertailu on sama lievä sääntö kuin kitun nimetVastaavat: nimet vastaavat, jos
yksikin viennin etu- tai sukunimen osa on lähes sama kuin jokin ONR:n nimen osa
(osat erotetaan välilyönneistä ja väliviivoista; editointietäisyys enintään 1,
tai 2 kun pidempi osa on vähintään 8 merkkiä; alle 3 merkin osat täsmälleen).
Nimenmuutos, jossa etunimi säilyy, ei siis nouse esiin.

Lisäksi rivi merkitään, kun viennin hetu ei ole ONR:n hetu eikä mikään sen
kaikkiHetut-arvoista: näin löytyy myös esim. saman sukunimen perheenjäsenen
oppijanumero. Syyt (sarake syy, ;-eroteltuna): EI_ONR:ssa, NIMET_ERI, HETU_ERI.
Sarake hetu_tasmaa: true, false, tyhjä (viennin rivillä ei hetua) tai
onr_ei_hetua (ONR:llä ei hetua lainkaan — ei merkitä yksinään eroksi).
"""

import argparse
import collections
import csv
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

COLUMNS = [
    "suorittajan_oid", "hetu", "sukupuoli", "sukunimi", "etunimet", "kansalaisuus",
    "katuosoite", "postinumero", "postitoimipaikka", "email", "suoritus_id",
    "last_modified", "tutkintopaiva", "tutkintokieli", "tutkintotaso",
    "jarjestajan_oid", "jarjestajan_nimi", "arviointipaiva", "as_ty", "as_ki",
    "as_rs", "as_py", "as_pu", "as_yl", "tark_saapumis_pvm", "tark_asiatunnus",
    "tark_osakokeet", "arvosana_muuttui", "perustelu", "tark_kasittely_pvm",
]
IDX = {name: i for i, name in enumerate(COLUMNS)}
ARVOSANAT = ["as_ty", "as_ki", "as_rs", "as_py", "as_pu", "as_yl"]

ENV_PRESETS = {
    "prod": (
        "https://prod.otuva.opintopolku.fi/kayttooikeus-service/oauth2/token",
        "https://prod.oppijanumerorekisteri.opintopolku.fi/oppijanumerorekisteri-service",
    ),
    "qa": (
        "https://qa.otuva.opintopolku.fi/kayttooikeus-service/oauth2/token",
        "https://qa.oppijanumerorekisteri.opintopolku.fi/oppijanumerorekisteri-service",
    ),
    "dev": (
        "https://dev.otuva.opintopolku.fi/kayttooikeus-service/oauth2/token",
        "https://dev.oppijanumerorekisteri.opintopolku.fi/oppijanumerorekisteri-service",
    ),
}
CALLER_ID = "1.2.246.562.10.00000000001.koto-rekisteri"
ERAKOKO = 5000
UUDELLEENYRITYKSET = 3

DELIMITER_ALIASES = {"tab": "\t", "\\t": "\t", "comma": ",", "semicolon": ";", "pipe": "|"}
DELIMITER_CANDIDATES = ("\t", ",", ";", "|")

OUT_COLUMNS = [
    "lahde", "solki_id", "suorittajan_oid", "tutkintopaiva",
    "dump_etunimet", "dump_sukunimi", "onr_etunimet", "onr_sukunimi",
    "syy", "hetu_tasmaa", "onr_oid", "onr_passivoitu", "onr_duplicate",
    "dump_hetu", "onr_hetu", "dump_sukupuoli", "onr_sukupuoli",
]

KOONTI_COLUMNS = [
    "suorittajan_oid", "dump_etunimet", "dump_sukunimi", "onr_etunimet", "onr_sukunimi",
    "syy", "hetu_tasmaa", "onr_oid", "onr_passivoitu", "onr_duplicate",
    "rivit", "tutkintopaivat", "solki_idt", "lahteet",
    "dump_hetu", "onr_hetu", "dump_sukupuoli", "onr_sukupuoli",
]
ONR_SUKUPUOLET = {"1": "M", "2": "N"}


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def to_null(value):
    if value is None:
        return None
    value = value.strip()
    return None if value in ("", "\\N") else value


# --- lähteen luku ---------------------------------------------------------

def read_text(source):
    if source.startswith("s3://"):
        import boto3

        bucket, _, key = source[len("s3://"):].partition("/")
        return boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    with open(source, encoding="utf-8") as f:
        return f.read()


def field_count(line, delimiter):
    return len(next(csv.reader([line], delimiter=delimiter, quotechar='"')))


def resolve_delimiter(text, override):
    if override:
        return DELIMITER_ALIASES.get(override, override)
    sample = next((line for line in text.splitlines() if line.strip()), "")
    for delimiter in DELIMITER_CANDIDATES:
        if field_count(sample, delimiter) == len(COLUMNS):
            return delimiter
    raise SystemExit(
        "VIRHE: erotinta ei tunnistettu (30 saraketta); kenttämäärät: "
        + str({repr(d): field_count(sample, d) for d in DELIMITER_CANDIDATES})
        + " — anna --delimiter",
    )


def read_rows(sources, delimiter_override, counts):
    rivit = []
    for source in sources:
        log(f"luetaan {source}")
        text = read_text(source)
        delimiter = resolve_delimiter(text, delimiter_override)
        lahde = source.rsplit("/", 1)[-1]
        for row in csv.reader(io.StringIO(text), delimiter=delimiter, quotechar='"'):
            if not row or not any(cell.strip() for cell in row):
                continue
            counts["riveja"] += 1
            if len(row) != len(COLUMNS):
                counts["rikkinaisia"] += 1
                continue
            if all(to_null(row[IDX[sarake]]) is None for sarake in ARVOSANAT):
                counts["ilman_arvosanaa"] += 1
                continue
            oid = to_null(row[IDX["suorittajan_oid"]])
            if not oid:
                counts["ilman_oidia"] += 1
                continue
            rivit.append((lahde, oid, row))
    return rivit


# --- nimien vertailu ------------------------------------------------------


def nimiosat(*nimet):
    return [
        osa
        for nimi in nimet if nimi is not None
        for osa in re.split(r"[\s-]+", nimi.lower())
        if osa
    ]


def editointietaisyys(a, b):
    edellinen = list(range(len(b) + 1))
    for i, ca in enumerate(a):
        nykyinen = [i + 1] + [0] * len(b)
        for j, cb in enumerate(b):
            nykyinen[j + 1] = min(edellinen[j] + (ca != cb), edellinen[j + 1] + 1, nykyinen[j] + 1)
        edellinen = nykyinen
    return edellinen[len(b)]


def lahes(a, b):
    if a == b:
        return True
    if min(len(a), len(b)) < 3:
        return False
    sallittu = 2 if max(len(a), len(b)) >= 8 else 1
    return editointietaisyys(a, b) <= sallittu


def nimet_vastaavat(etunimet, sukunimi, onr_etunimet, onr_sukunimi):
    """Sama sääntö kuin kitun OppijanumeroTroubleshooting.nimetVastaavat."""
    onr = nimiosat(onr_etunimet, onr_sukunimi)
    return any(lahes(n, o) for n in nimiosat(etunimet, sukunimi) for o in onr)


def hetu_tasmaa(hetu, henkilo):
    if not hetu:
        return ""
    onr_hetut = {h.strip().upper() for h in [henkilo.get("hetu")] + (henkilo.get("kaikkiHetut") or []) if h}
    if not onr_hetut:
        return "onr_ei_hetua"
    return str(hetu.strip().upper() in onr_hetut).lower()


def vertaa(oid, row, henkilo):
    """Palauttaa tulosrivin kentät; syy on tyhjä, kun rivi on kunnossa."""
    etunimet = to_null(row[IDX["etunimet"]])
    sukunimi = to_null(row[IDX["sukunimi"]])
    dump = {
        "dump_etunimet": etunimet,
        "dump_sukunimi": sukunimi,
        "dump_hetu": to_null(row[IDX["hetu"]]),
        "dump_sukupuoli": to_null(row[IDX["sukupuoli"]]),
    }
    if henkilo is None:
        return {"syy": "EI_ONR:ssa", **dump}
    hetu = hetu_tasmaa(dump["dump_hetu"], henkilo)
    onr_sukupuoli = henkilo.get("sukupuoli")
    syyt = []
    if not nimet_vastaavat(etunimet, sukunimi, henkilo.get("etunimet"), henkilo.get("sukunimi")):
        syyt.append("NIMET_ERI")
    if hetu == "false":
        syyt.append("HETU_ERI")
    onr_oid = henkilo.get("oidHenkilo")
    return {
        "syy": ";".join(syyt),
        **dump,
        "onr_etunimet": henkilo.get("etunimet"),
        "onr_sukunimi": henkilo.get("sukunimi"),
        "hetu_tasmaa": hetu,
        "onr_oid": onr_oid if onr_oid and onr_oid != oid else "",
        "onr_passivoitu": str(bool(henkilo.get("passivoitu"))).lower(),
        "onr_duplicate": str(bool(henkilo.get("duplicate"))).lower(),
        "onr_hetu": henkilo.get("hetu"),
        "onr_sukupuoli": ONR_SUKUPUOLET.get(onr_sukupuoli, onr_sukupuoli),
    }


# --- ONR ------------------------------------------------------------------

def lue_salaisuus(secret_id):
    import boto3

    return boto3.client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"]


class Tokenit:
    def __init__(self, token_url, client_id, client_secret):
        self._tunnukset = (token_url, client_id, client_secret)
        self.token = self._hae()

    def _hae(self):
        token_url, client_id, client_secret = self._tunnukset
        data = urllib.parse.urlencode({
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }).encode()
        req = urllib.request.Request(token_url, data=data,
                                     headers={"Content-Type": "application/x-www-form-urlencoded"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)["access_token"]
        except urllib.error.HTTPError as e:
            raise SystemExit(f"VIRHE: tokenin haku epäonnistui: HTTP {e.code} {token_url}: "
                             f"{e.read().decode(errors='replace')[:500]}")

    def uusi(self):
        log("token vanhentunut, haetaan uusi")
        self.token = self._hae()


def hae_era(onr_url, tokenit, oidit):
    body = json.dumps(oidit).encode()
    token_uusittu = False
    yritys = 0
    while True:
        yritys += 1
        req = urllib.request.Request(
            onr_url.rstrip("/") + "/henkilo/masterHenkilosByOidList", data=body,
            headers={
                "Authorization": f"Bearer {tokenit.token}",
                "Caller-Id": CALLER_ID,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=300) as r:
                return json.load(r) or {}
        except urllib.error.HTTPError as e:
            vastaus = e.read().decode(errors="replace")[:500]
            if e.code == 401 and not token_uusittu:
                tokenit.uusi()
                token_uusittu = True
                yritys -= 1
                continue
            if e.code in (401, 403):
                raise SystemExit(
                    f"VIRHE: ONR vastasi HTTP {e.code}: {vastaus}\n"
                    "  Eräkutsu vaatii oikeuden OPPIJANUMEROREKISTERI_REKISTERINPITAJA_READ OPH:n\n"
                    "  juuriorganisaatioon 1.2.246.562.10.00000000001 (client koto-rekisteri).",
                )
            if e.code < 500 or yritys > UUDELLEENYRITYKSET:
                raise SystemExit(f"VIRHE: ONR vastasi HTTP {e.code}: {vastaus}")
            log(f"ONR HTTP {e.code}, yritetään uudelleen ({yritys}/{UUDELLEENYRITYKSET})")
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if yritys > UUDELLEENYRITYKSET:
                raise SystemExit(f"VIRHE: ONR ei vastaa ({onr_url}): {e}")
            log(f"ONR-yhteysvirhe {e}, yritetään uudelleen ({yritys}/{UUDELLEENYRITYKSET})")
        time.sleep(2 ** yritys)


def hae_henkilot(onr_url, tokenit, oidit, sleep):
    henkilot = {}
    for alku in range(0, len(oidit), ERAKOKO):
        era = oidit[alku:alku + ERAKOKO]
        henkilot.update(hae_era(onr_url, tokenit, era))
        log(f"...{min(alku + ERAKOKO, len(oidit))}/{len(oidit)} oppijanumeroa haettu, "
            f"{len(henkilot)} löytyi")
        if sleep:
            time.sleep(sleep)
    if oidit and not henkilot:
        log("VAROITUS: ONR ei palauttanut yhtään henkilöä, vaikka kutsu onnistui. Oikeus "
            "REKISTERINPITAJA_READ suodattaa rivit pois, jos se on myönnetty muuhun kuin OPH:n "
            "juuriorganisaatioon — tarkista oikeus ennen kuin tulkitset tuloksen.")
    return henkilot


# --- koonti --------------------------------------------------------------


def nimiavain(nimi):
    return " ".join((nimi or "").split()).casefold()


class Koonti:
    def __init__(self):
        self.ryhmat = {}

    def lisaa(self, tulosrivi):
        avain = (
            tulosrivi["suorittajan_oid"],
            nimiavain(tulosrivi["dump_etunimet"]),
            nimiavain(tulosrivi["dump_sukunimi"]),
        )
        ryhma = self.ryhmat.get(avain)
        if ryhma is None:
            ryhma = {
                "rivi": tulosrivi,
                "rivit": 0,
                "tutkintopaivat": set(),
                "solki_idt": set(),
                "lahteet": set(),
                "syyt": set(),
                "hetu_tasmaa": set(),
                "dump_hetu": set(),
                "dump_sukupuoli": set(),
            }
            self.ryhmat[avain] = ryhma
        ryhma["rivit"] += 1
        for kentta, arvo in (
            ("tutkintopaivat", tulosrivi["tutkintopaiva"]),
            ("solki_idt", tulosrivi["solki_id"]),
            ("lahteet", tulosrivi["lahde"]),
            ("hetu_tasmaa", tulosrivi.get("hetu_tasmaa")),
            ("dump_hetu", tulosrivi.get("dump_hetu")),
            ("dump_sukupuoli", tulosrivi.get("dump_sukupuoli")),
        ):
            if arvo:
                ryhma[kentta].add(arvo)
        ryhma["syyt"].update(s for s in tulosrivi["syy"].split(";") if s)

    def kirjoita(self, polku):
        with open(polku, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=KOONTI_COLUMNS)
            writer.writeheader()
            for ryhma in self.ryhmat.values():
                rivi = ryhma["rivi"]
                writer.writerow({
                    **{k: rivi.get(k, "") for k in (
                        "suorittajan_oid", "dump_etunimet", "dump_sukunimi", "onr_etunimet",
                        "onr_sukunimi", "onr_oid", "onr_passivoitu", "onr_duplicate",
                        "onr_hetu", "onr_sukupuoli",
                    )},
                    "syy": ";".join(sorted(ryhma["syyt"])),
                    "hetu_tasmaa": ";".join(sorted(ryhma["hetu_tasmaa"])),
                    "rivit": ryhma["rivit"],
                    "tutkintopaivat": ";".join(sorted(ryhma["tutkintopaivat"])),
                    "solki_idt": ";".join(sorted(ryhma["solki_idt"], key=lambda x: (len(x), x))),
                    "lahteet": ";".join(sorted(ryhma["lahteet"])),
                    "dump_hetu": ";".join(sorted(ryhma["dump_hetu"])),
                    "dump_sukupuoli": ";".join(sorted(ryhma["dump_sukupuoli"])),
                })
        return len(self.ryhmat)


def koontipolku(out):
    runko, piste, paate = out.rpartition(".")
    return f"{runko}-koonti.{paate}" if piste else f"{out}-koonti"


# --- pääohjelma -----------------------------------------------------------

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", action="append", required=True, help="s3://… tai paikallinen polku; toistettava")
    p.add_argument("--env", choices=sorted(ENV_PRESETS), default="prod")
    p.add_argument("--token-url")
    p.add_argument("--onr-url")
    p.add_argument("--client-id", default="koto-rekisteri")
    p.add_argument("--client-secret", default=os.environ.get("ONR_CLIENT_SECRET"),
                   help="ohittaa Secrets Managerin (myös ONR_CLIENT_SECRET)")
    p.add_argument("--secret-id", default="palvelukayttaja-oauth-password")
    p.add_argument("--out", default="oppijanumerotarkistus.csv")
    p.add_argument("--koonti", help="koonti-CSV: yksi rivi per oppijanumero + viennin nimet "
                                    "(oletus: --out-tiedoston nimi + -koonti)")
    p.add_argument("--limit", type=int, help="tarkista enintään N eri oppijanumeroa")
    p.add_argument("--sleep", type=float, default=0.0, help="tauko erien välillä (s)")
    p.add_argument("--delimiter", help="'tab', 'comma', ';', '|' tai merkki (oletus: tunnistetaan)")
    p.add_argument("--dry-run", action="store_true", help="lue vienti, älä kutsu ONR:ää")
    args = p.parse_args()

    token_url = args.token_url or ENV_PRESETS[args.env][0]
    onr_url = args.onr_url or ENV_PRESETS[args.env][1]

    counts = {"riveja": 0, "rikkinaisia": 0, "ilman_arvosanaa": 0, "ilman_oidia": 0}
    rivit = read_rows(args.source, args.delimiter, counts)

    oidit = list(dict.fromkeys(oid for _, oid, _ in rivit))
    counts["eri_oppijanumeroita"] = len(oidit)
    if args.limit is not None:
        oidit = oidit[:args.limit]
        mukana = set(oidit)
        rivit = [r for r in rivit if r[1] in mukana]
    counts["tarkistettavia_riveja"] = len(rivit)
    counts["tarkistettavia_oppijanumeroita"] = len(oidit)

    if args.dry_run:
        log(f"dry-run: {counts}")
        return

    log(f"ONR: {onr_url}  token: {token_url}  client: {args.client_id}")
    secret = args.client_secret if args.client_secret is not None else lue_salaisuus(args.secret_id)
    tokenit = Tokenit(token_url, args.client_id, secret)
    henkilot = hae_henkilot(onr_url, tokenit, oidit, args.sleep)

    erot = collections.Counter()
    hetuvertailu = collections.Counter()
    virheelliset_oidit = set()
    koonti = Koonti()
    with open(args.out, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=OUT_COLUMNS)
        writer.writeheader()
        for lahde, oid, row in rivit:
            tulos = vertaa(oid, row, henkilot.get(oid))
            if "hetu_tasmaa" in tulos:
                hetuvertailu[tulos["hetu_tasmaa"] or "viennissa_ei_hetua"] += 1
            if not tulos["syy"]:
                continue
            erot[tulos["syy"]] += 1
            virheelliset_oidit.add(oid)
            tulosrivi = {
                "lahde": lahde,
                "solki_id": to_null(row[IDX["suoritus_id"]]),
                "suorittajan_oid": oid,
                "tutkintopaiva": to_null(row[IDX["tutkintopaiva"]]),
                **tulos,
            }
            writer.writerow(tulosrivi)
            koonti.lisaa(tulosrivi)

    log(f"luku: {counts}")
    log(f"erot (riveinä): {dict(erot)}")
    log(f"hetuvertailu (ONR:sta löytyneet rivit): {dict(hetuvertailu)}")
    log(f"eroavia oppijanumeroita: {len(virheelliset_oidit)}")
    koonti_out = args.koonti or koontipolku(args.out)
    ryhmia = koonti.kirjoita(koonti_out)
    log(f"tulos: {args.out}")
    log(f"koonti: {koonti_out} ({ryhmia} eri oppijanumero + nimet -yhdistelmää)")


if __name__ == "__main__":
    main()
