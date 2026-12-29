#!/usr/bin/env python3
"""Poistaa listatut oppijanumerot YKI-suorituksilta kitun eräajon avulla.

Syöte on tekstitiedosto, jossa on yksi oppijanumero riviä kohden. Skripti ei itse
muuta suorituksia: se lisää oppijanumerot kitun jonotauluun
yki_oppijanumeron_poistopyynto, ja kitun eräajo "Poista listatut oppijanumerot
YKI-suorituksilta" mitätöi KOSKI-opiskeluoikeudet ja tyhjentää oppijanumerot. Eräajo
käynnistetään kitun db-scheduler-käyttöliittymästä (Run now).

Poisto koskee JOKAISTA YKI-suoritusta, jolla on listattu oppijanumero, myös
oppijanumeron oikean omistajan suorituksia. KOSKI-mitätöintiä ei voi perua.

Ajetaan AWS CloudShellissä sillä tilillä, jonka kantaa käsitellään. Kantaan
yhdistetään RDS Data API:lla, joten OAuth2-tunnuksia ei tarvita. ARN:t:

    CLUSTER_ARN=$(aws rds describe-db-clusters \\
        --query "DBClusters[?DatabaseName=='kios'].DBClusterArn" --output text)
    SECRET_ARN=$(aws secretsmanager list-secrets \\
        --query "SecretList[?contains(Name,'DbStackSecret')].ARN" --output text)
    export CLUSTER_ARN SECRET_ARN

    # 1. Kuivaharjoitus: ei muuta mitään, kirjoittaa CSV:n käsiteltävistä suorituksista
    python3 yki_oppijanumeroiden_poisto.py --input oidit.txt --out suoritukset.csv
    # 2. Viisi ensimmäistä jonoon, sitten eräajo käyttöliittymästä, sitten tarkistus
    python3 yki_oppijanumeroiden_poisto.py --input oidit.txt --lisaa-jonoon --limit 5 --confirm-prod
    python3 yki_oppijanumeroiden_poisto.py --input oidit.txt --tila
    # 3. Loput jonoon, eräajo uudelleen, tarkistus
    python3 yki_oppijanumeroiden_poisto.py --input oidit.txt --lisaa-jonoon --confirm-prod

Jonoon lisätään vain oppijanumerot, joilla on suorituksia ja jotka eivät jo odota
jonossa. Epäonnistuneita ei tarvitse lisätä uudelleen: eräajo yrittää niitä joka ajolla.
"""

import argparse
import csv
import os
import re
import sys

OID = re.compile(r"1\.2\.246\.562\.(?:24|98)\.\d+")
TUOTANTOTILI = "515966535475"
ERAKOKO = 200

SUORITUKSET_SQL = """
SELECT CAST(suorittajan_oid AS text),
       solki_id,
       CAST(max(tutkintopaiva) AS text),
       count(*),
       string_agg(DISTINCT CAST(koski_opiskeluoikeus AS text), '|')
FROM yki_suoritus
WHERE CAST(suorittajan_oid AS text) = ANY(string_to_array(:oidit, ','))
GROUP BY suorittajan_oid, solki_id
ORDER BY 1, 2
"""

JONO_SQL = """
SELECT CAST(oppijanumero AS text), CAST(kasitelty AS text), virhe
FROM yki_oppijanumeron_poistopyynto
WHERE CAST(oppijanumero AS text) = ANY(string_to_array(:oidit, ','))
"""

LISAA_SQL = """
INSERT INTO yki_oppijanumeron_poistopyynto (oppijanumero)
SELECT CAST(oid AS henkilo_oid) FROM unnest(string_to_array(:oidit, ',')) AS t(oid)
ON CONFLICT (oppijanumero) DO UPDATE SET lisatty = now(), kasitelty = NULL, virhe = NULL
"""

CSV_SARAKKEET = ["oppijanumero", "solki_id", "tutkintopaiva", "versioita", "mitatoitavat_opiskeluoikeudet"]


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def lue_oidit(rivit):
    """Palauttaa oppijanumerot järjestyksessä ilman toistoja; virheellinen rivi keskeyttää."""
    oidit, virheelliset = {}, []
    for numero, rivi in enumerate(rivit, 1):
        arvo = rivi.replace("\ufeff", "").strip()
        if not arvo:
            continue
        if OID.fullmatch(arvo):
            oidit[arvo] = None
        else:
            virheelliset.append(f"rivi {numero}: {arvo!r}")
    if virheelliset:
        raise SystemExit("VIRHE: syötteessä on virheellisiä oppijanumeroita:\n  " + "\n  ".join(virheelliset[:20]))
    if not oidit:
        raise SystemExit("VIRHE: syötteessä ei ole yhtään oppijanumeroa")
    return list(oidit)


def arvo(kentta):
    if kentta.get("isNull"):
        return None
    return next(iter(kentta.values()))


class Kanta:
    def __init__(self, client, cluster_arn, secret_arn, database):
        self.client = client
        self.yhteys = {"resourceArn": cluster_arn, "secretArn": secret_arn, "database": database}

    def _aja_erissa(self, sql, oidit):
        for alku in range(0, len(oidit), ERAKOKO):
            yield self.client.execute_statement(
                **self.yhteys,
                sql=sql,
                parameters=[{"name": "oidit", "value": {"stringValue": ",".join(oidit[alku:alku + ERAKOKO])}}],
            )

    def _hae(self, sql, oidit):
        return [
            [arvo(kentta) for kentta in rivi]
            for vastaus in self._aja_erissa(sql, oidit)
            for rivi in vastaus.get("records", [])
        ]

    def suoritukset(self, oidit):
        return self._hae(SUORITUKSET_SQL, oidit)

    def jono(self, oidit):
        return {oid: (kasitelty, virhe) for oid, kasitelty, virhe in self._hae(JONO_SQL, oidit)}

    def lisaa_jonoon(self, oidit):
        for _ in self._aja_erissa(LISAA_SQL, oidit):
            pass


def odottaa(oid, jono):
    return oid in jono and jono[oid][0] is None


def jonoon_lisattavat(oidit, suoritukset, jono, limit):
    loytyvat = {rivi[0] for rivi in suoritukset}
    lisattavat = [oid for oid in oidit if oid in loytyvat and not odottaa(oid, jono)]
    return lisattavat if limit is None else lisattavat[:limit]


def yhteenveto(oidit, suoritukset):
    loytyvat = {rivi[0] for rivi in suoritukset}
    opiskeluoikeuksia = sum(len(rivi[4].split("|")) for rivi in suoritukset if rivi[4])
    log(f"oppijanumeroita listalla: {len(oidit)}")
    log(f"  joilla on YKI-suorituksia: {len(loytyvat)}")
    log(f"  joilla ei ole YKI-suorituksia: {len(oidit) - len(loytyvat)}")
    log(f"suorituksia, joilla on listattu oppijanumero: {len(suoritukset)}")
    log(f"mitätöitäviä KOSKI-opiskeluoikeuksia: {opiskeluoikeuksia}")
    if suoritukset:
        paivat = [rivi[2] for rivi in suoritukset]
        log(f"tutkintopäivät: {min(paivat)} – {max(paivat)}")


def kuivaharjoitus(oidit, suoritukset, polku):
    with open(polku, "w", encoding="utf-8", newline="") as f:
        kirjoittaja = csv.writer(f)
        kirjoittaja.writerow(CSV_SARAKKEET)
        kirjoittaja.writerows([kentta if kentta is not None else "" for kentta in rivi] for rivi in suoritukset)
    yhteenveto(oidit, suoritukset)
    log(f"suoritukset: {polku}")
    log("KUIVAHARJOITUS: mitään ei muutettu")


def tulosta_tila(oidit, suoritukset, jono):
    epaonnistuneet = {oid: jono[oid][1] for oid in oidit if odottaa(oid, jono) and jono[oid][1]}
    odottavat = [oid for oid in oidit if odottaa(oid, jono) and not jono[oid][1]]
    log(f"jonossa odottaa: {len(odottavat)}")
    log(f"käsitelty: {sum(1 for oid in oidit if oid in jono and jono[oid][0])}")
    log(f"epäonnistunut: {len(epaonnistuneet)}")
    for oid, virhe in epaonnistuneet.items():
        log(f"  {oid}:")
        for rivi in virhe.splitlines():
            log(f"    {rivi}")
    log(f"suorituksia, joilla on yhä listattu oppijanumero: {len(suoritukset)}")
    for rivi in suoritukset[:20]:
        log(f"  solki_id {rivi[1]}: {rivi[0]}")
    if len(suoritukset) > 20:
        log(f"  … ja {len(suoritukset) - 20} muuta")


def main(argv=None, client=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="tekstitiedosto, yksi oppijanumero riviä kohden")
    p.add_argument("--out", default="yki-oppijanumeroiden-poisto.csv", help="kuivaharjoituksen CSV")
    toiminto = p.add_mutually_exclusive_group()
    toiminto.add_argument("--lisaa-jonoon", action="store_true", help="lisää oppijanumerot eräajon jonoon")
    toiminto.add_argument("--tila", action="store_true", help="näytä jonon ja suoritusten tilanne")
    p.add_argument("--limit", type=int, help="lisää jonoon enintään N uutta oppijanumeroa")
    p.add_argument("--confirm-prod", action="store_true", help="vaaditaan --lisaa-jonoon-ajoon tuotannossa")
    p.add_argument("--cluster-arn", default=os.environ.get("CLUSTER_ARN"))
    p.add_argument("--secret-arn", default=os.environ.get("SECRET_ARN"))
    p.add_argument("--database", default="kios")
    p.add_argument("--region", default="eu-west-1")
    args = p.parse_args(argv)

    if not args.cluster_arn or not args.secret_arn:
        p.error("tarvitaan --cluster-arn ja --secret-arn (tai CLUSTER_ARN ja SECRET_ARN)")
    if args.limit is not None and (args.limit < 1 or not args.lisaa_jonoon):
        p.error("--limit on positiivinen luku ja vaatii valitsimen --lisaa-jonoon")
    tuotanto = f":{TUOTANTOTILI}:" in args.cluster_arn
    if args.lisaa_jonoon and tuotanto and not args.confirm_prod:
        p.error("tuotannossa --lisaa-jonoon vaatii myös valitsimen --confirm-prod")

    with open(args.input, encoding="utf-8") as f:
        oidit = lue_oidit(f)

    if client is None:
        import boto3

        client = boto3.client("rds-data", region_name=args.region)
    kanta = Kanta(client, args.cluster_arn, args.secret_arn, args.database)
    suoritukset = kanta.suoritukset(oidit)

    if args.tila:
        tulosta_tila(oidit, suoritukset, kanta.jono(oidit))
    elif args.lisaa_jonoon:
        lisattavat = jonoon_lisattavat(oidit, suoritukset, kanta.jono(oidit), args.limit)
        mukana = set(lisattavat)
        yhteenveto(lisattavat, [rivi for rivi in suoritukset if rivi[0] in mukana])
        kanta.lisaa_jonoon(lisattavat)
        log(f"lisätty jonoon: {len(lisattavat)}")
        log('Käynnistä kitun db-scheduler-käyttöliittymästä "Poista listatut oppijanumerot YKI-suorituksilta".')
    else:
        kuivaharjoitus(oidit, suoritukset, args.out)


if __name__ == "__main__":
    main()
