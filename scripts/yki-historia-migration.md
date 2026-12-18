# YKI historia -migraatio — runbook

Analyse a historical YKI suoritus CSV in S3 and migrate it into the register.
Two scripts cover the flow:

| Phase            | Script                                                 | Purpose                                              |
| ---------------- | ------------------------------------------------------ | ---------------------------------------------------- |
| 1. Analysis      | `scripts/duckdb_session.sh`                            | Query the CSV in place with DuckDB (read-only).      |
| 2. Migrate       | `scripts/migrate_yki_historia.py`                      | Map each row → JSON and POST to `/yki/api/suoritus`. |
| 3. Aukon kirjaus | `scripts/load_yki_historia_siirtymattomat.py`          | Lataa siirtymättä jääneet rivit karanteenitauluun.   |
| Oppijanumerot    | `scripts/yki_historia_oppijanumerotarkistus.py`        | Etsii viennin virheelliset oppijanumerot ONR:stä.    |
| Oppijanumerot    | `scripts/yki_virheellisten_oppijanumeroiden_poisto.py` | Poistaa ne ja mitätöi KOSKI-opiskeluoikeudet.        |

Lokakuun 2026 jälkisiirto ajettiin skriptillä `scripts/yki_jalkisiirto.sh`, joka yhdistää
vaiheet 2 ja 3 ja valitsee siirrettävät rivit `solki_id`:n anti-joinilla kantaa vasten.

## Tila 14.10.2026: palautettu selvitystä varten

Skriptit poistettiin ajon jälkeen (`e67f7414`, `43a1e272`) ja palautettiin, jotta Solkin ja
kitun YKI-suoritusmäärien eroa voidaan selvittää. Kaikki alla kuvattu ei enää toimi:

- **Oppijanumerohaun reitit on poistettu** (`POST /yki/api/oppijanumero-haku` ja
  `/oppijanumero-haku-hetulista`), joten `--backfill-oids` ja `--hetu-batch` saavat 404:n.
  Varsinainen `POST /yki/api/suoritus` toimii, ja pelkkä `--dry-run` laskee
  oppijanumerottomat rivit `unresolved`-luvuksi kutsumatta mitään rajapintaa.
- **Näkymä `/yki/historia-siirtymattomat` ja sen CSV on poistettu.** Karanteenitaulua luetaan
  SQL:llä RDS Data API:n kautta (ks. vaihe 3).
- **V129 ja V132 siirsivät karanteenin oppijanumerottomat rivit rekisteriin**
  (`yki_suoritus.suorittajan_oid IS NULL`), joten karanteeniin jäi vain muuntumattomia rivejä.
- **`yki-historia-upload-stack` on purettu, mutta ämpäri on yhä olemassa.**
  `kitu-yki-historia-upload-prod` jäi `RETAIN`in vuoksi, joten Solkin uusi vienti ladataan
  sinne kuten ennenkin (ks. alla).
- `duckdb_session.sh` on suljetun PR #3461:n versio: `raw` trimmaa kentät ja muuntaa `\N`:n
  NULLiksi samoin kuin migraatioskriptin `to_null()`, ja `raw_verbatim` on data sellaisenaan
  luettuna. Pelkkä `nullstr := '\N'` laski oppijanumerottomia rivejä liian vähän, koska
  `'\N '` (perässä välilyönti) ei täsmää siihen.

### Uuden viennin lataus ämpäriin

Ulkopuolinen lähettäjä saa kertakäyttöisen PUT-osoitteen, jonka OPH:n ylläpitäjä luo omalta
koneeltaan `oph-ktr-prod`-profiililla (`scripts/ensure_aws_profiles.sh`):

```bash
./scripts/yki_historia_upload_presign.sh --key yki-historia-2021-2025.csv
```

Skripti tulostaa osoitteen ja valmiin `curl --upload-file` -rivin lähettäjälle. Osoite on
oletuksena voimassa 7 vuorokautta (SigV4:n yläraja, `--ttl`), ja yksi tiedosto saa olla
enintään 5 Gt. `aws s3 presign` ei kelpaa tähän, koska se osaa tehdä vain GET-osoitteita.
Apuri allekirjoittaa osoitteen ilman tarkistussummaa
(`requestChecksumCalculation: "WHEN_REQUIRED"`). SDK:n oletus allekirjoittaisi tyhjän rungon
CRC32:n (`x-amz-checksum-crc32=AAAAAA==`), jolloin S3 hylkäisi oikean tiedoston.
Ladattu tiedosto luetaan CloudShellissä suoraan `s3://`-polusta (vaihe 1).

### Täsmäytys Solkiin vuosittain

Kitun tilastosivu laskee jokaisesta `solki_id`:stä vain viimeisimmän version, vuosittain
`tutkintopaiva`n mukaan. Sama luku jaettuna oppijanumerottomiin:

```sql
SELECT EXTRACT(YEAR FROM tutkintopaiva)::int AS vuosi,
       count(*) AS suorituksia,
       count(*) FILTER (WHERE suorittajan_oid IS NULL) AS ilman_oppijanumeroa
FROM (SELECT DISTINCT ON (solki_id) solki_id, tutkintopaiva, suorittajan_oid
      FROM yki_suoritus
      ORDER BY solki_id, last_modified DESC, id DESC) viimeisin
GROUP BY 1 ORDER BY 1;

SELECT left(tutkintopaiva, 4) AS vuosi, syyluokka::text, count(*)
FROM yki_historia_siirtymaton GROUP BY 1, 2 ORDER BY 1, 2;
```

Solkin vastaava luku: "Source export completeness" -kohdan MySQL-kyselyt vuosirajalla, joka
kattaa vertailtavat vuodet (`dropped_oid_null` = oppijanumerottomat). Kitun rajapinta
hylkää oppijanumerottoman suorituksen 400:lla, joten Solkin omaa reittiä sellainen ei tule
kituun koskaan. Rekisterissä oppijanumerottomia on vain historiasiirron (V129/V132) kautta.
Jos käytössä on lähde-CSV, sama jako DuckDB:llä:

```sql
SELECT left(tutkintopaiva, 4) AS vuosi, count(*) AS rivit,
       count(*) FILTER (WHERE suorittajan_oid IS NULL) AS ilman_oppijanumeroa
FROM raw GROUP BY 1 ORDER BY 1;
```

### Jälkisiirto 2016–2020 (lokakuu 2026, ajettu)

Alkuperäinen siirto rajattiin lähteen `last_modified < 2017-01-01`, ja sen jälkeen muokatut rivit
oletettiin tulleen kituun Solkin omaa reittiä — vuosilta 2016–2020 puuttui silti ~1 900
suoritusta. `scripts/yki_jalkisiirto.sh` (parametriton CloudShell-skripti) valitsi lähde-CSV:stä
rivit, joiden `solki_id`tä ei ole rekisterissä **eikä** karanteenissa, lähetti oppijanumerolliset
(380) rajapintaan ja latasi pysyvästi siirtymättömät (1 490) karanteeniin
(`lahdetiedosto = 'yki-historia-2.csv#jalkisiirto'`). ~80 % puuttuvista oli oppijanumerottomia,
mikä on todennäköinen syy siihen ettei Solkin oma reitti tuonut niitä. Migraatio **V132** siirsi
karanteenista oppijanumerottomat rekisteriin ja hylkäsi vanhentuneet kielikoodit vuodesta 2017
alkaen. Karanteeniin jäi kaksi oppijanumerollista vuoden 2017 riviä, jotka rajapinta hylkäsi
puuttuvan sukunimen vuoksi.

### Puuttuvien siirto 2021–2026 (lokakuu 2026)

Solkin 2021–2026-viennistä puuttuvat suoritukset siirretään skriptillä
`scripts/yki_puuttuvien_siirto.sh`. Se valitsee puuttuvat `yki_puuttuvat_suoritukset.py`:llä
(solki_id:n anti-join kantaa vasten, rajaus rivin omalla tutkintopäivällä), lähettää
oppijanumerolliset rajapintaan ja lataa siirtymättä jääneet karanteeniin
(`lahdetiedosto = '<avain>.csv#puuttuvat'`). Migraatio **V133** siirtää karanteenista
oppijanumerottomat rekisteriin, joten sen PR mergetään vasta kun skripti on ajettu eikä
ohimenevästi epäonnistuneita enää ole. Ota Aurora-snapshot ennen ajoa.

```bash
REF=<commit>
mkdir -p ~/yki-puuttuvat && cd ~/yki-puuttuvat
for f in yki_puuttuvien_siirto.sh yki_puuttuvat_suoritukset.py migrate_yki_historia.py \
    load_yki_historia_siirtymattomat.py; do
  curl -fsSLO "https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/${REF}/scripts/${f}"
done
bash yki_puuttuvien_siirto.sh s3://kitu-yki-historia-upload-prod/<avain>.csv 2026-04-01
```

Toinen parametri on tutkintopäivän yläraja (ei mukana): 2026-04-01 rajaa siirron maaliskuun 2026
loppuun, koska todistuskieli on pakollinen 1.4.2026 alkaen eikä viennissä ole sitä.
Vuoden 2026 riveiltä hetu pudotetaan sekä rajapintaan lähetettäessä että karanteeniin ladattaessa.

V133 lisää V132:een kolme rajapinnan sääntöä, joita aiemmassa aineistossa ei tarvittu:
todistuskieli on pakollinen 1.4.2026 alkaen, tarkistusarvioinnin käsittelypäivä ei saa olla ennen
saapumispäivää, ja muuttuneiden osakokeiden on oltava tarkistettujen osajoukko.

### Virheelliset oppijanumerot (joulukuu 2026)

Osa viennin riveistä kantaa toisen henkilön oppijanumeroa, jolloin suoritus näkyy KOSKI-järjestelmän
kautta väärälle henkilölle. Korjaus on kaksivaiheinen:

1. **`yki_historia_oppijanumerotarkistus.py`** hakee viennin jokaisen oppijanumeron
   oppijanumerorekisteristä (`POST henkilo/masterHenkilosByOidList`, kitun oma ONR-identiteetti
   `koto-rekisteri`, salaisuus `palvelukayttaja-oauth-password` luetaan Secrets Managerista) ja
   kirjoittaa CSV:hen rivit, joilla on syy:
   - `NIMET_ERI`: yksikään etu- tai sukunimen osa ei ole lähellä ONR:n nimiä (sama sääntö kuin
     kitun `nimetVastaavat`), joten nimenmuutos tai kirjoitusvirhe ei riitä;
   - `HETU_ERI`: viennin henkilötunnus ei ole ONR:n `hetu` eikä yksikään `kaikkiHetut`-arvoista
     (löytää esim. sukulaisen oppijanumeron, jolla on sama sukunimi);
   - `EI_ONR:ssa`: ONR ei tunne oppijanumeroa.

   Rivit, joilla ei ole yhtään arvosanaa (`as_ty` … `as_yl` kaikki tyhjiä), ohitetaan.
   Rivikohtaisen tuloksen lisäksi skripti kirjoittaa koonnin `<out>-koonti.csv` (`--koonti`): yksi
   rivi kutakin oppijanumeron ja viennin nimien yhdistelmää kohden, ja tutkintopäivät, `solki_id`:t
   ja syyt koottuna `;`-eroteltuina. Koonti on tarkastelua varten; poistoskripti lukee rivikohtaista
   tulosta.

   Tulosteessa ei ole henkilötunnuksia, mutta siinä on nimiä: pidä se CloudShellissa.
   Pelkkä `HETU_ERI` voi olla viennin katkaistu tai väärin kirjoitettu henkilötunnus, joten käy
   ne läpi ennen vaihetta 2 (nimet vastaavat niillä määritelmän mukaan).

2. **`yki_virheellisten_oppijanumeroiden_poisto.py`** lukee vaiheen 1 CSV:n ja kutsuu jokaiselle
   (solki_id, oppijanumero)-parille kitun reittiä `POST /yki/api/virheellinen-oppijanumero`.
   Kitu mitätöi KOSKI-järjestelmästä opiskeluoikeuden, jonka se on lähettänyt suoritukselle tällä
   oppijanumerolla, ja poistaa oppijanumeron suorituksen jokaiselta versiolta, jolla se on.
   Ilman oppijanumeroa suoritusta ei lähetetä KOSKI-järjestelmään eikä
   ilmoittautumisjärjestelmään, ja tietosivu näyttää KOSKI-tilana "Opiskeluoikeus mitätöity".
   Oletuksena ajo on kuivaharjoitus. Reitti on avoin vain asetuksen
   `kitu.yki.virheellinenOppijanumero.sallitutKutsujat` asiakkaille (tuotannossa migraation
   asiakas), joten muut saavat 403:n.

```bash
REF=<commit>
mkdir -p ~/yki-oppijanumerot && cd ~/yki-oppijanumerot
for f in yki_historia_oppijanumerotarkistus.py yki_virheellisten_oppijanumeroiden_poisto.py; do
  curl -fsSLO "https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/${REF}/scripts/${f}"
done

# 1. Tarkistus: ensin 20 oppijanumeroa (varmistaa, että CloudShell tavoittaa ONR:n), sitten kaikki.
python3 yki_historia_oppijanumerotarkistus.py --env prod --limit 20 \
  --source s3://kitu-yki-historia-upload-prod/<avain>.csv --out smoke.csv
python3 yki_historia_oppijanumerotarkistus.py --env prod \
  --source s3://kitu-yki-historia-upload-prod/<avain1>.csv \
  --source s3://kitu-yki-historia-upload-prod/<avain2>.csv --out oppijanumerotarkistus.csv
# → oppijanumerotarkistus.csv (rivit) ja oppijanumerotarkistus-koonti.csv (koonti)

# 2. Poisto: kuivaharjoitus, sitten viisi, sitten loput (jatkaa raportista).
export KITU_CLIENT_ID=... KITU_CLIENT_SECRET=...
python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \
  --input oppijanumerotarkistus.csv --out poisto-kuiva.jsonl
python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \
  --input oppijanumerotarkistus.csv --out poisto.jsonl --toteuta --confirm-prod --limit 5
python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \
  --input oppijanumerotarkistus.csv --out poisto.jsonl --toteuta --confirm-prod
```

Yksittäisen suorituksen voi käsitellä ilman tarkistuksen tulosta: `--oppijanumero <oid> --solki-id <id>`
(`--solki-id` toistettava, raportin syy on `KASIN`). `--input`in kanssa `--oppijanumero` rajaa tuloksen
tämän oppijanumeron riveihin.

```bash
python3 yki_virheellisten_oppijanumeroiden_poisto.py --env prod \
  --oppijanumero 1.2.246.562.24.12345678901 --solki-id 123456 --out kasin.jsonl
```

`--syy NIMET_ERI` (toistettava) rajaa poiston syyn mukaan. Raportin tilat: `ok`, `ei_loydy`
(suorituksella ei ole enää tätä oppijanumeroa, esim. jo poistettu tai Solki on korjannut sen),
`ei_muunnettavissa` (KOSKI-pyyntöä ei voi muodostaa; mitään ei muutettu) ja `koski_hylkasi`
(KOSKI-järjestelmä hylkäsi mitätöinnin; mitään ei muutettu). Ota Aurora-snapshot ennen
toteuttavaa ajoa.

**Huomioita:**

- Tarkistus kattaa vain oppijanumerot, jotka olivat viennissä. Migraatio haki
  oppijanumerottomille riveille oppijanumeron henkilötunnuksella, eikä niitä tarkisteta.
- Jos Solki lähettää suorituksen myöhemmin uudelleen samalla väärällä oppijanumerolla, kitu
  tallentaa sen uutena versiona ja KOSKI-siirto luo opiskeluoikeuden uudelleen väärälle
  henkilölle. Oppijanumero on korjattava myös Solkiin, jos suoritus on siellä yhä.

## Safety boundary (read first)

The CSV is **sensitive personal data**. Keep it inside AWS end to end:

- Run **both** scripts from **AWS CloudShell in the account that owns the bucket**
  (prod = `515966535475`, profile `oph-ktr-prod`, `eu-west-1`). The data never
  touches a laptop or any external service.
- Analysis is read-only. Migration writes to prod — **take an Aurora snapshot first**,
  and go dry-run → smoke test → full.
- Keep the report / payload files in CloudShell; don't `aws s3 cp` them out.
- Suoritukset go into the **register** through the validated API
  (`POST /yki/api/suoritus`), never a raw DB write — so validation, dedup, KOSKI
  forwarding and ilmoittautumisjärjestelmä notification all run. The single documented
  exception is **phase 3**, which writes the karanteenitaulu `yki_historia_siirtymaton`
  straight over the RDS Data API: those rows are not suoritukset, nothing reads them into
  the register, and none of that machinery applies to them.

## The data (as verified for the 2011–2020 export)

- 76,848 rows, headerless, comma-separated, `"`-quoted, **30 columns** in
  `YkiSuoritusCsv` order. (The migrate script auto-detects the delimiter —
  tab/comma/`;`/`|` — by which one yields 30 fields; override with `--delimiter`.)
- NULLs are the MySQL sentinel **`\N`** (from `SELECT … INTO OUTFILE`).
- Enum encodings already valid (`M/N/E`, `fin/swe/eng/…`, `PT/KT/YT`); no legacy codes.
- All dates well-formed once `\N`→NULL. **204 rows** carry a real tarkistusarviointi.
- No duplicate Solki ids, no natural-key collisions → straight 1:1 load.

If you point the tools at a **different** export, re-run the checks below before trusting
the layout — the column names and `\N` handling are baked in on the assumption of this
30-column Solki format.

## Source export completeness (rows the export SQL silently drops)

The export was produced with
`FROM suoritus s JOIN osallistuja o ON s.osallistuja = o.nro JOIN jarjestaja j ON s.jarjestaja = j.oid WHERE o.oid IS NOT NULL AND YEAR(s.pvm) BETWEEN 2011 AND 2020`.
Four of its filters drop rows **without any error**:

| Clause                      | Silently drops                                                  |
| --------------------------- | --------------------------------------------------------------- |
| `WHERE o.oid IS NOT NULL`   | all suoritukset of participants with no oppijanumero            |
| inner join to `jarjestaja`  | suoritukset whose `jarjestaja` is NULL or unmatched             |
| inner join to `osallistuja` | orphaned suoritukset with no matching participant row           |
| `YEAR(s.pvm)`               | rows with NULL `pvm` (`YEAR(NULL)` is NULL, never in the range) |

Quantify against the source MySQL before accepting an export as complete:

```sql
-- baseline, ignoring every join/filter
SELECT COUNT(*) FROM suoritus s WHERE YEAR(s.pvm) BETWEEN 2011 AND 2020;

-- dropped by the oid filter; the has_hetu split shows how many are recoverable via ONR
SELECT COUNT(*)                                                    AS after_osallistuja_join,
       SUM(o.oid IS NULL)                                          AS dropped_oid_null,
       SUM(o.oid IS NULL AND o.hetu IS NOT NULL AND o.hetu <> '')  AS dropped_oid_null_but_has_hetu
FROM suoritus s JOIN osallistuja o ON s.osallistuja = o.nro
WHERE YEAR(s.pvm) BETWEEN 2011 AND 2020;

-- dropped by the jarjestaja inner join
SELECT COUNT(*) FROM suoritus s
JOIN osallistuja o ON s.osallistuja = o.nro
LEFT JOIN jarjestaja j ON s.jarjestaja = j.oid
WHERE YEAR(s.pvm) BETWEEN 2011 AND 2020 AND o.oid IS NOT NULL AND j.oid IS NULL;

-- orphaned suoritukset + NULL exam dates
SELECT SUM(o.nro IS NULL) FROM suoritus s
LEFT JOIN osallistuja o ON s.osallistuja = o.nro
WHERE YEAR(s.pvm) BETWEEN 2011 AND 2020;
SELECT COUNT(*) FROM suoritus WHERE pvm IS NULL;
```

Rows without an oppijanumero could not be POSTed as-is anyway — `henkilo.oid` is a
required field of `POST /yki/api/suoritus`, and the suoritus API only verifies a given
OID against ONR, it never resolves one from the hetu. Recovering those rows is what
the OID backfill flow is for (see "OID backfill" under Phase 2).

## Phase 1 — analysis

```bash
# fresh CloudShell: the launcher installs DuckDB, wires up S3, and builds a
# `raw` view with the 30 named columns (\N mapped to NULL).
./scripts/duckdb_session.sh s3://kitu-yki-historia-upload-prod/<key>.csv
```

Then write your own SQL against `raw`. Useful checks:

```sql
-- shape
SELECT count(*) FROM raw;
DESCRIBE raw;

-- enum domains (expect only M/N/E ; PT/KT/YT ; fin/swe/eng/deu/fra/ita/rus/sme/spa)
SELECT sukupuoli, count(*) FROM raw GROUP BY 1 ORDER BY 2 DESC;
SELECT tutkintotaso, count(*) FROM raw GROUP BY 1 ORDER BY 2 DESC;
SELECT tutkintokieli, count(*) FROM raw GROUP BY 1 ORDER BY 2 DESC;

-- date parseability (non-zero = would be rejected on import)
SELECT
  count(*) FILTER (WHERE last_modified IS NOT NULL AND TRY_CAST(last_modified AS TIMESTAMPTZ) IS NULL) AS bad_last_modified,
  count(*) FILTER (WHERE tutkintopaiva IS NOT NULL AND TRY_CAST(tutkintopaiva AS DATE) IS NULL)        AS bad_tutkintopaiva
FROM raw;

-- duplicates the app would collapse on upsert
SELECT count(*) FROM (SELECT suoritus_id FROM raw GROUP BY 1 HAVING count(*) > 1);
SELECT count(*) FROM (SELECT 1 FROM raw GROUP BY suorittajan_oid, tutkintopaiva, tutkintokieli, tutkintotaso HAVING count(*) > 1);

-- tarkistus rows the server would 400 (käsittelypäivä before saapumispäivä);
-- the migrate script does NOT pre-check this locally
SELECT count(*) FROM raw
WHERE TRY_CAST(tark_kasittely_pvm AS DATE) < TRY_CAST(tark_saapumis_pvm AS DATE);
```

`.quit` to exit. See the script header for options (`AWS_REGION`, header/positional fallback).

## Phase 2 — migration

This migration only loads records last modified before 2017, hence
`--modified-before 2017-01-01` on every command.

```bash
# 1. Dry run: map + local-check all rows, POST nothing.
./scripts/migrate_yki_historia.py --source s3://kitu-yki-historia-upload-prod/<key>.csv \
    --modified-before 2017-01-01 --dry-run --out report.jsonl --emit-payloads payloads.jsonl
grep '"ok": false' report.jsonl        # rows that would be rejected, with reasons

# 2. Smoke test: 5 real rows against prod → expect HTTP 200.
./scripts/migrate_yki_historia.py --source s3://.../<key>.csv --env prod --confirm-prod \
    --modified-before 2017-01-01 --client-id "$CID" --client-secret "$CSECRET" --limit 5 --out report.jsonl

# 3. Full run: resumable — re-running skips rows already recorded ok.
./scripts/migrate_yki_historia.py --source s3://.../<key>.csv --env prod --confirm-prod \
    --modified-before 2017-01-01 --client-id "$CID" --client-secret "$CSECRET" --out report.jsonl
```

Raportti huuhdellaan levylle joka rivillä, joten keskeytyneenkin ajon tila on tallessa:
CloudShell-istunnon katkeaminen ei hukkaa tietoa jo siirretyistä riveistä. Jatka ajamalla
sama komento uudelleen; `--fast-resume` ohittaa jo siirretyt rivit ennen payloadin
rakentamista ja paikallisia tarkistuksia, mikä nopeuttaa pitkän tiedoston läpikäyntiä
olennaisesti silloin kun suurin osa riveistä on jo siirretty. Lopputulos on sama kummallakin
tavalla.

Only rows that were really POSTed (`action=posted`, `ok=true`) resume as `skipped_done`,
so pointing the dry run, the smoke test and the full run at the same `report.jsonl` is
safe: the dry run's records are ignored, and the smoke test's five rows are correctly
skipped. A row that failed to POST is retried on the next run.

- `--modified-before YYYY-MM-DD` migrates only rows whose `last_modified` is strictly
  before that date (UTC); the rest are counted as `filtered` in the run summary. Omit it
  to migrate every row.
- Credentials: pass `--client-id/--client-secret` or set `KITU_CLIENT_ID` /
  `KITU_CLIENT_SECRET`. This is the palvelukäyttäjä OAuth client allowed to POST YKI
  suoritukset.
- The report (`report.jsonl`) has one line per row: `{solki_id, ok, action, http,
response|issues}`. Re-running with the same `--out` skips rows already POSTed
  (idempotent anyway — the API upserts on the Solki id).
- `--failed-out` kerää **kaikki siirtämättä jääneet rivit yhteen tiedostoon** sellaisenaan
  ja lisää syyn 31. sarakkeeksi: puuttuva oppijanumero, paikallisten tarkistusten hylkäämät,
  API:n hylkäämät POSTit, rikkinäiset rivit ja jäsentymättömät `last_modified`-arvot. Tämä on
  se tiedosto josta kannattaa rakentaa siivoustaulu jatkokäsittelyä varten. Syysarake on
  tarkoituksella ylimääräinen: jos siivottu tiedosto syötetään takaisin `--source`:ksi ilman
  sarakkeen poistoa, ajo kaatuu sarakemäärään sen sijaan että lukisi datan väärin.
  (`--unresolved-out` on edelleen eri asia: vain oppijanumerottomat, 30 saraketta, suoraan
  uudelleen syötettävissä.)
- Local pre-checks skip rows that would 400 (no osat, invalid arvosana for the taso,
  `arvosanaMuuttui ⊄ tarkistetut`) so they're reported without a wasted POST. They do
  **not** cover everything the server checks — notably `tark_kasittely_pvm <
tark_saapumis_pvm` is rejected server-side only (see the Phase 1 pre-check).
- `--sleep N` throttles between POSTs; `--limit N` caps the run; `--delimiter` overrides
  the auto-detected field delimiter (accepts `tab`, `comma`, `;`, `|`, or a literal char).

> Note: `--limit N` caps the number of input rows read, before filtering — so with
> `--modified-before`, a small `--limit` may migrate fewer than N rows if early rows are
> filtered out.

### OID backfill (rows without oppijanumero)

For a source CSV that contains rows without `suorittajan_oid` (see "Source export
completeness"), a pre-pass resolves OIDs from hetu + names through kitu's
`POST /yki/api/oppijanumero-haku` (same `YKI_TALLENNUS` OAuth2 client as the suoritus
POST; the endpoint queries ONR `yleistunniste/hae` and falls back to
`OppijanumeroTroubleshootingService` name combinations — each etunimi as kutsumanimi,
swapped etunimet/sukunimi).

It is **not** resolve-only. ONR's `yleistunniste/hae` is `findOrCreate`
(`YleistunnisteServiceImpl`): when the hetu is unknown to ONR, `YksilointiServiceImpl.exists`
queries **VTJ (DVV) live**, and the henkilö is **created** if VTJ knows the hetu and the
names match. The endpoint is gated on `YLEISTUNNISTE_LUONTI`, which kitu necessarily holds
— without it the call would 403 instead of answering. A row therefore stays unresolved on
only two outcomes: **409** (the person is in ONR or VTJ but the source names differ — in
this data the rule rather than the exception) or **404** (VTJ does not know the hetu
either). Note also that `hae` attaches the henkilö to the **caller's** organisations, so it
writes to the register; it is not a lookup.

```bash
# Pre-pass: resolve OIDs for OID-less rows into a resumable map. POSTs no suoritukset.
./scripts/migrate_yki_historia.py --source s3://.../<key>.csv --env prod --confirm-prod \
    --client-id "$CID" --client-secret "$CSECRET" \
    --backfill-oids --oid-map oid_map.jsonl --unresolved-out unresolved.csv --sleep 0.1

# Migration run: --oid-map injects the resolved OIDs; rows still without an OID are
# diverted to --unresolved-out and reported as action=unresolved, never POSTed.
./scripts/migrate_yki_historia.py --source s3://.../<key>.csv --env prod --confirm-prod \
    --client-id "$CID" --client-secret "$CSECRET" \
    --oid-map oid_map.jsonl --unresolved-out unresolved.csv --out report.jsonl
```

- `--oid-map` (JSONL, one `{solki_id, oid, reason}` per attempted row) is resumable:
  re-running the pre-pass skips already-attempted solki_ids. For a **later retry round**
  use a **fresh** map file — the map records failed attempts too, so reusing it would
  skip people who exist in ONR by now.
- `--unresolved-out` accumulates the still-unresolved rows verbatim in the same
  30-column headerless layout, deduplicated on solki_id, so the file is **directly
  usable as `--source`** in a later round. It contains hetus, names and addresses —
  same safety boundary as the source CSV, keep it in AWS.
- The pre-pass respects `--modified-before` and `--limit`, so it only resolves rows the
  migration would actually load.
- **A 502 `(BadRequest)` is a per-row data fault, not an outage.** kitu maps every ONR
  answer except not-found to 502 with the text "Yritä myöhemmin uudestaan", so the
  exception name in the body is the only signal: `(BadRequest)` means ONR rejected that
  row (a malformed hetu, usually) and retrying gives the same 400. Such rows are recorded
  in the map with a reason and the pass continues. Genuine transients (other 502s, 5xx,
  connection errors) are counted as `transient` and deliberately **not** written to the
  map, so a resume retries them. 401 refreshes the token once; 403 or a second 401 stops
  the pass (exit 1).
- Hetus are checked locally (format, century marker, checksum, calendar date) before a
  lookup is spent, and recorded as `virheellinen hetu (...)`. `--no-hetu-check` bypasses
  it if you would rather let ONR decide.
- Lookups are cached per person — `(hetu, etunimet, sukunimi)`, case-folded with inner
  whitespace collapsed — so one person's several suoritukset cost one ONR call. The
  `cache_hits` counter shows how many rows were answered without a call; the oid map still
  gets one record per row, so resuming is unaffected.

#### `--hetu-batch`: haku pelkillä henkilötunnuksilla

Nimillä tehty haku vastaa **409:llä aina kun rekisterin nimet eroavat lähdeaineiston
nimistä** — vanhassa datassa se on pikemminkin sääntö kuin poikkeus, ja ONR:n koodi
osoittaa 409:n tarkoittavan "henkilö on olemassa, nimet eivät täsmää". `--hetu-batch`
ohittaa nimet kokonaan ja ratkaisee oppijanumerot erissä (1 000 hetua/kutsu):

```bash
./scripts/migrate_yki_historia.py --source unresolved_r2.csv --env prod --confirm-prod \
    --modified-before 2017-01-01 --client-id "$CID" --client-secret "$CSECRET" \
    --backfill-oids --hetu-batch \
    --oid-map oid_map_hetut.jsonl --unresolved-out unresolved_r3.csv
```

- Vaatii palvelinpuolen `POST /yki/api/oppijanumero-haku-hetulista` -rajapinnan **ja**
  oppijanumerorekisterin oikeuden **`rekisterinpitäjä read` (`REKISTERINPITAJA_READ`) OPH:n
  juuriorganisaatioon `1.2.246.562.10.00000000001`**. Muuhun organisaatioon myönnettynä
  kutsu onnistuu mutta rekisteri suodattaa rivit pois, jolloin vastaus on tyhjä — skripti
  varoittaa erikseen tästä tilanteesta.
- **403 ja 502 tarkoittavat eri asioita.** Kitu kääntää oppijanumerorekisterin virheet
  502:ksi, joten paljas 403 tulee aina kitun omasta valtuutuksesta: hetulistahaku on rajattu
  nimettyihin kutsujiin (`kitu.yki.hetulistahaku.sallitutKutsujat`), koska pelkällä
  hetulla tehtävää hakua ei voi avata `YKI_TALLENNUS`-oikeudelle — se on myönnetty myös
  Solkin tiedonsiirrolle. 502, jonka tekstissä lukee "oppijanumerorekisteri vastasi HTTP
  403", kertoo puuttuvasta `REKISTERINPITAJA_READ`-oikeudesta, ja 404 siitä ettei rajapinta
  ole vielä ympäristössä. Kaikki kolme pysäyttävät ajon.
- Hetut lähetetään myös niiltä riveiltä jotka eivät läpäise paikallista tarkistusta: erän
  paikka ei maksa mitään, ja virheellinen tarkistusmerkki jää vain löytymättä. Näin myös
  kirjoitusvirheelliset hetut tulevat kokeilluiksi kerran.
- Saman henkilön monta suoritusta vievät yhden paikan erässä, mutta oid-karttaan kirjoitetaan
  rivikohtainen tietue, joten resume toimii ennallaan. Erä joka ei vastannut jätetään
  **kokonaan kirjaamatta**, jolloin seuraava ajo yrittää sen uudelleen.
- **Hetulistahaku ei luo ketään.** `henkiloPerustietosByHenkiloHetuList` lukee vain
  oppijanumerorekisterin oman taulun eikä kysy VTJ:ltä mitään. Nimihaku on siis ainoa reitti
  joka voi luoda henkilön VTJ:n tiedoista. Reitit täydentävät toisiaan: hetulista näkee
  vanhentuneiden nimien läpi, nimihaku luo ne joita rekisterissä ei vielä ole.

```bash
# Later round, when ONR knows more people: feed the leftover file back in.
./scripts/migrate_yki_historia.py --source unresolved.csv --env prod --confirm-prod \
    --client-id "$CID" --client-secret "$CSECRET" \
    --backfill-oids --oid-map oid_map_round2.jsonl --unresolved-out unresolved2.csv
./scripts/migrate_yki_historia.py --source unresolved.csv --env prod --confirm-prod \
    --client-id "$CID" --client-secret "$CSECRET" \
    --oid-map oid_map_round2.jsonl --unresolved-out unresolved2.csv --out report2.jsonl
```

## Phase 3 — siirtymättä jääneiden rivien lataus (`load_yki_historia_siirtymattomat.py`)

Migraatioajon `--failed-out`-tiedosto on ainoa tallenne siitä mikä **ei** siirtynyt, ja se
elää vain CloudShellissä. Tämä vaihe siirtää sen kitun karanteenitauluun
`yki_historia_siirtymaton` (migraatio V127), jota virkailija katselee osoitteessa
`/yki/historia-siirtymattomat` ja josta saa CSV:n. Taulu **ei ole osa rekisteriä**: siitä ei
lähde mitään KOSKEen, oppijanumerorekisteriin eikä ilmoittautumisjärjestelmään.

### Tarkista ensin ettei aukkoon ole päätynyt ratkeavia rivejä

Latausskripti laskee itse tarkistusluvut, joten aja se ensin `--dry-run`illa — se ei tarvitse
tunnuksia eikä kirjoita mitään:

```bash
./load_yki_historia_siirtymattomat.py --source failed_final.csv \
    --lahdetiedosto yki-historia-2.csv --oid-map oid_map_yhdistetty.jsonl --dry-run
```

Funnelin kolme oppijanumeroa koskevaa lukua on tarkoituksella erotettu, ja juuri ne
kertovat onko lataus ylipäätään oikea seuraava askel:

| Luku                     | Merkitys                                                                                                                                                                                               |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `oid_haku_epaonnistui`   | Haku yritettiin ja se kirjasi syyn (katkaistu hetu, tarkistusmerkki, ei ONR:ssä). Näistä aukko koostuu.                                                                                                |
| `oid_hakua_ei_yritetty`  | Riviä ei ole oid-kartassa lainkaan. **Nämä eivät ole aukkoa** vaan kesken jäänyt kierros: aja `--backfill-oids` tuoreella kartalla ja migraatio uudelleen ennen latausta.                              |
| `oid_ratkennut_kartassa` | Kartasta löytyy oppijanumero, mutta migraatioajo kirjasi rivin silti oppijanumerottomaksi = **karttaa ei käytetty ajossa**. Skripti varoittaa tästä erikseen. Aja migraatio uudelleen `--oid-map`illa. |

Vertailukohta: 25.9.2026 ajo raportoi `8 890 unresolved`, kun taustatyön perusteella
pysyvästi ratkeamattomia oli ~2 443. Ero on juuri se mitä nämä luvut erottelevat — lataa
vasta kun tiedät kummasta on kyse.

### Lataus

Taulun on oltava tuotannossa ennen latausta: V127 menee prodiin normaalin `main`-deployn
mukana. Varmista ensin että taulu on olemassa, ja hae ARN:t:

```bash
CLUSTER_ARN=$(aws rds describe-db-clusters \
  --query "DBClusters[?DatabaseName=='kios'].DBClusterArn" --output text)
SECRET_ARN=$(aws secretsmanager list-secrets \
  --query "SecretList[?contains(Name,'DbStackSecret')].ARN" --output text)

aws rds-data execute-statement --resource-arn "$CLUSTER_ARN" --secret-arn "$SECRET_ARN" \
  --database kios --sql "SELECT count(*) FROM yki_historia_siirtymaton"

./load_yki_historia_siirtymattomat.py --source failed_final.csv \
    --lahdetiedosto yki-historia-2.csv --oid-map oid_map_yhdistetty.jsonl \
    --cluster-arn "$CLUSTER_ARN" --secret-arn "$SECRET_ARN" --confirm-prod
```

- Kirjoitus tapahtuu **RDS Data API:n** kautta (`enableDataApi: true`,
  `infra/lib/db-stack.ts`). Ei tunnelia, ei bastionia, ei uutta HTTP-rajapintaa — ja
  aineisto pysyy AWS:ssä. Tunnukset tulevat CloudShellin omasta istunnosta.
- **Toistettavissa**: rivit upsertataan `solki_id`:n perusteella. Aja `--limit 5`
  savutestinä ensin; uudelleenajo ei monista mitään.
- Rikkinäiset rivit (väärä sarakemäärä) menevät talteen kokonaisina `raw_rivi`-sarakkeeseen
  ilman `solki_id`:tä. Koska NULL ei ole ristiriidassa itsensä kanssa, skripti poistaa saman
  lähdetiedoston tunnisteettomat rivit ennen latausta, jotta uudelleenajo pysyy
  idempotenttina.
- `--batch-size` on oletuksena 200 riviä/kutsu, mikä pysyy hyvin Data API:n 4 MiB:n
  pyyntörajan alla 31 kentän riveille.
- Syysarake talletetaan sellaisenaan, ja sen rinnalle johdetaan `syyluokka`, jottei
  ryhmittely jäsennä vapaata tekstiä:

| Migraatioskriptin syy                        | `syyluokka`                |
| -------------------------------------------- | -------------------------- |
| `ei oppijanumeroa`                           | `EI_OPPIJANUMEROA`         |
| `ei yhtään osakoetta` yms. paikalliset       | `PAIKALLINEN_VALIDOINTI`   |
| `HTTP 400: ...`                              | `API_HYLKASI`              |
| `odotettiin 30 saraketta, saatiin N`         | `RIKKINAINEN_RIVI`         |
| `last_modified ei jäsenny, ei voi suodattaa` | `LAST_MODIFIED_EI_JASENNY` |
| tunnistamaton                                | `MUU`                      |

- `--unresolved-out`-tiedostoa **ei** syötetä tähän: siinä on 30 saraketta eikä syytä, ja
  skripti kaatuu sarakemäärään ennen kuin lukee datan väärin. `--failed-out` on
  oppijanumerottomien ylijoukko, joten se riittää yksin.

### Uusintakierros: `--prune`

Kun migraatio ajetaan uudelleen (esim. ONR tuntee nyt useamman henkilön, tai kitun
oppijanumerohaku on korjattu), osa riveistä siirtyy rekisteriin eikä enää esiinny uudessa
`--failed-out`-tiedostossa. Lataus yksinään **ei poista niitä taulusta**, koska se vain
upsertaa `solki_id`:n perusteella — taulu jäisi näyttämään siirtymättöminä rivejä jotka ovat
jo rekisterissä. `--prune` poistaa ne lopuksi:

```bash
# Katso ensin mitä tulossa on; dry-run ei tarvitse tunnuksia eikä ota yhteyttä kantaan.
./load_yki_historia_siirtymattomat.py --source failed_r4.csv \
    --lahdetiedosto yki-historia-2.csv --oid-map oid_map_r4.jsonl --dry-run --prune

./load_yki_historia_siirtymattomat.py --source failed_r4.csv \
    --lahdetiedosto yki-historia-2.csv --oid-map oid_map_r4.jsonl \
    --cluster-arn "$CLUSTER_ARN" --secret-arn "$SECRET_ARN" --confirm-prod --prune
```

- **`--lahdetiedoston` on oltava sama kuin alkuperäisessä latauksessa.** Prune rajaa siihen,
  joten eri nimellä se ei osu mihinkään ja vanhat rivit jäävät orvoiksi vanhan nimen alle.
- Poisto perustuu `ladattu`-sarakkeeseen: jokainen tässä ajossa kirjoitettu rivi saa tuoreen
  arvon (uusi rivi sarakkeen oletuksesta, päivitetty `ON CONFLICT`-lauseesta), joten ajon
  aloitushetkeä vanhemmiksi jäävät tasan ne jotka puuttuvat syötteestä. Aikaraja luetaan
  **kannan omasta kellosta** (`SELECT now()`), ei CloudShellin, jottei kellojen ero poista
  juuri kirjoitettuja rivejä.
- Prune ajetaan vasta kun **jokainen** erä on kirjoitettu. Kesken jäänyt lataus ei poista
  mitään, koska muuten se pyyhkisi rivit jotka olivat vain vielä kirjoittamatta.
- **Tyhjä syöte ei poista kaikkea.** Jos uusi `--failed-out` on tyhjä, skripti varoittaa ja
  ohittaa prunen: katkennut migraatioajo tuottaa samannäköisen tiedoston kuin täydellinen
  onnistuminen, eikä ero saa olla koko taulun kokoinen. Poista jäännökset silloin käsin.
- Ilman `--prune` lataus käyttäytyy täsmälleen kuten ennen.

### Täsmäytys

```bash
aws rds-data execute-statement --resource-arn "$CLUSTER_ARN" --secret-arn "$SECRET_ARN" \
  --database kios --sql "SELECT syyluokka, count(*) FROM yki_historia_siirtymaton GROUP BY 1 ORDER BY 2 DESC"
```

Jakauman on vastattava `--dry-run`in funnelia ja kokonaismäärän `failed_final.csv`:n
rivimäärää. Lopuksi avaa `/yki/historia-siirtymattomat` virkailijana ja lataa CSV kertaalleen.

### Testit

`python3 scripts/test_load_yki_historia_siirtymattomat.py` (31 tapausta, stdlib unittest, ei
CI:ssä) kattaa syyluokittelun, rikkinäiset rivit, oid-kartan täydennyksen, erotintunnistuksen
ja SQL:n muodon.

### Column → JSON mapping (reference)

CSV row → `Henkilosuoritus<YkiSuoritus>`. Every field is trimmed of surrounding
whitespace/tabs and `\N`/empty is mapped to null.

- `henkilo`: suorittajan_oid→oid, plus hetu, sukupuoli, sukunimi, etunimet, kansalaisuus,
  katuosoite, postinumero, postitoimipaikka, email. (`maa` omitted — not in the export.)
- `suoritus`: tyyppi=`yleinenkielitutkinto`, tutkintotaso, kieli, todistuskieli=null,
  jarjestaja{oid,nimi}, tutkintopaiva, arviointipaiva, lahdejarjestelmanId={id: suoritus_id,
  lahde: `Solki`}.
- `osat`: one `{tyyppi, arvosana}` per **non-null** grade column
  (as_ty→TY, as_ki→KI, as_rs→RS, as_py→PY, as_pu→PU, as_yl→YL).
- `arviointitila`: `ARVIOITU` when arviointipaiva present else `ARVIOITAVA`. Prod runs
  `kitu.yki.convertLegacyArviointitila.enabled=true`, so enrichment re-derives the real
  state (`laskeArviointitila`): tarkistusarviointi with käsittelypäivä →
  `TARKISTUSARVIOITU`, without → `TARKISTUSARVIOITAVA`; otherwise all arvosanat ≥ 9 →
  `EI_SUORITUSTA`, else `ARVIOITU`. The derived state always satisfies the
  arviointitila↔arvosanat and tarkistusarviointi-sallittu validations.
- `tarkistusarviointi` (only when tark_saapumis_pvm present): saapumispaiva, kasittelypaiva,
  asiatunnus, perustelu, and the **bitmask** ints tark_osakokeet / arvosana_muuttui decoded
  to osa-code lists (`PU=1, KI=2, TY=4, PY=8`; RS/YL cannot appear).

## Open items / decisions

- **Prod host + OAuth token URL are a best guess** in the script's `ENV_PRESETS`,
  extrapolated from the dev/test values in `scripts/upload_yki_suoritus.sh`. Verify them,
  or override with `--host` / `--token-url`. The script prints the resolved prod URLs and
  refuses to POST to prod without `--confirm-prod`.
- **The 204 tarkistus rows land as `TARKISTUSARVIOITU`** (those with a käsittelypäivä; any
  without one land as `TARKISTUSARVIOITAVA`), **not `TARKISTUSARVIOINTI_HYVAKSYTTY`.**
  The JSON import path cannot set the "approved" state. If these historical tarkistukset
  should be `HYVAKSYTTY`, do a follow-up DB update after import or adjust the import — a
  domain decision.
- **The current 2011–2020 export contains no OID-less rows** (`WHERE o.oid IS NOT NULL`
  filtered them out at the source), so the OID backfill only matters once a re-export
  without that filter is available — see "Source export completeness" for the queries
  that quantify what it excluded.
- **People ONR has never seen cannot be backfilled** — the haku endpoint is
  resolve-only. The remainder is now **documented** in kitu: phase 3 loads every
  non-migrated row into `yki_historia_siirtymaton`, visible at
  `/yki/historia-siirtymattomat`. Whether those people should additionally be _created_ in
  ONR (a capability kitu doesn't have) is still a domain decision.
- **The haku endpoint (`POST /yki/api/oppijanumero-haku`) is a bulk hetu→OID lookup**
  kept at the same trust level as suoritus creation (`YKI_TALLENNUS`). Consider
  removing it once the migration is complete.

## Troubleshooting

- `glob('s3://…')` errors / boto3 `AccessDenied` → wrong account or expired session; check
  you're in CloudShell in the bucket's account, or `aws sso login`.
- Migration rows returning HTTP 400 → read `response` in the report; the field path in the
  `TiedonsiirtoFailure` points at the offending value. HTTP 401 → wrong client credentials
  or the palvelukäyttäjä lacks YKI rights.
- Migrate script errors `could not auto-detect a delimiter giving 30 columns` → it prints
  the field counts per candidate delimiter; pass `--delimiter` explicitly, or the file
  isn't the expected layout at all.
- DuckDB reads garbage / wrong column count → the file isn't the 30-column Solki layout;
  re-read positionally (`header := false`, no `names`) and re-derive the mapping.
