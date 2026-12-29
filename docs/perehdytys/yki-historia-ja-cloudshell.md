# YKI-historiaviennit ja skriptien ajo CloudShellissä

_Päivitetty viimeksi 29.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

Solki lähettää uudet YKI-suoritukset rajapintaan yksi kerrallaan. Joskus tarvitaan kuitenkin koko
aineisto kerralla: vanhat suoritukset pitää siirtää rekisteriin, tai Solkin ja
Kielitutkintorekisterin määrät eivät täsmää. Silloin Solkista pyydetään **vienti**, iso
CSV-tiedosto, jota käsitellään skripteillä AWS CloudShellissä.

Sivu etenee samassa järjestyksessä kuin työ: vienti S3:een, CloudShell auki, aineiston
tutkiminen, vertailu tietokantaan ja puuttuvien siirto. CloudShell-osio ja skriptin mallipohja
sopivat mihin tahansa kertaluonteiseen tuotantoajoon, eivät vain YKI-vienteihin.

| Agenda                             |
| ---------------------------------- |
| 1. Työn kulku                      |
| 2. Mitä viennissä on               |
| 3. Vienti Solkista S3:een          |
| 4. CloudShell                      |
| 5. Aineiston tutkiminen DuckDB:llä |
| 6. Vertailu tietokantaan           |
| 7. Puuttuvien suoritusten siirto   |
| 8. Oman skriptin kirjoittaminen    |
| 9. Harjoittele omalla koneella     |
| 10. Kun jokin menee vikaan         |
| Kysymykset                         |
| 11. Lisälukemista                  |

## 1. Työn kulku

```
Solki ──PUT──> S3-säiliö ──> CloudShell ──> raportti: mitä puuttuu
                                 │
                                 ├─ oppijanumero on ──> POST /yki/api/suoritus ──> rekisteri
                                 │
                                 └─ ei siirry ──> karanteenitaulu ──> Flyway-migraatio ──> rekisteri
```

Kolme periaatetta ohjaa kaikkea:

1. **Aineisto pysyy AWS:ssä.** Viennissä on henkilötunnuksia, nimiä ja osoitteita. Sitä ei
   ladata omalle koneelle, eikä sen rivejä liitetä Slackiin, tikettiin tai Claudelle. Tästä syystä
   skriptit ajetaan CloudShellissä.
2. **Ensin lue, sitten kuivaharjoittele, sitten kirjoita vähän, ja vasta lopuksi kaikki.**
3. **Skriptin voi aina ajaa uudelleen.** Istunto voi katketa milloin vain, joten uudelleenajo
   jatkaa siitä, mihin jäätiin, eikä tee mitään kahdesti.

## 2. Mitä viennissä on

Vienti on Solkin MySQL-tietokannasta otettu CSV, jossa on 30 saraketta kiinteässä
järjestyksessä **ilman otsikkoriviä**. Yksi rivi on yksi suoritus.

| Sarakkeet | Sisältö                                                                                                                             |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| 1–10      | Henkilö: `suorittajan_oid`, `hetu`, `sukupuoli`, `sukunimi`, `etunimet`, `kansalaisuus`, osoite ja `email`                          |
| 11–15     | Suoritus: `suoritus_id`, `last_modified`, `tutkintopaiva`, `tutkintokieli`, `tutkintotaso`                                          |
| 16–18     | `jarjestajan_oid`, `jarjestajan_nimi`, `arviointipaiva`                                                                             |
| 19–24     | Arvosanat osakokeittain: `as_ty`, `as_ki`, `as_rs`, `as_py`, `as_pu`, `as_yl`                                                       |
| 25–30     | Tarkistusarviointi: `tark_saapumis_pvm`, `tark_asiatunnus`, `tark_osakokeet`, `arvosana_muuttui`, `perustelu`, `tark_kasittely_pvm` |

Nämä on hyvä tietää ennen kuin laskee aineistosta mitään:

- **`suoritus_id` on Kielitutkintorekisterin `solki_id`.** Se on ainoa luotettava tapa yhdistää
  viennin rivi rekisterin suoritukseen.
- **Puuttuva arvo on `\N`**, ei tyhjä. Kentissä on myös ylimääräisiä välilyöntejä, joten `\N`
  voi olla muodossa `\N` + välilyönti. Skriptit siistivät molemmat.
- **`tark_osakokeet` ja `arvosana_muuttui` ovat bittimaskeja:** PU = 1, KI = 2, TY = 4, PY = 8.
  Arvo 5 tarkoittaa siis puhumista ja tekstin ymmärtämistä.
- **Oppijanumero voi puuttua.** Rajapinta ei hyväksy tällaista suoritusta, joten Solkin tavallinen
  tiedonsiirto ei tuo sitä koskaan. Se on tavallisin syy siihen, että määrät eroavat.
- **Todistuskieltä ei ole viennissä**, vaikka se on pakollinen tutkintopäivästä 1.4.2026 alkaen.

### Onko vienti täydellinen

Vienti syntyy Solkissa ajettavasta SQL-kyselystä, ja kyselyn rajaukset pudottavat rivejä
ilman virhettä. Kysy viennin tekijältä kysely ja tarkista siitä nämä:

| Kyselyssä                          | Mitä jää pois                             |
| ---------------------------------- | ----------------------------------------- |
| `WHERE o.oid IS NOT NULL`          | Kaikki oppijanumerottomat                 |
| `JOIN jarjestaja` (ei `LEFT JOIN`) | Suoritukset, joiden järjestäjä puuttuu    |
| `YEAR(s.pvm) BETWEEN …`            | Suoritukset, joilta puuttuu tutkintopäivä |

Pyydä samalla kokonaismäärä vuosittain ilman liitoksia ja rajauksia. Siihen verrataan osiossa 5
laskettuja määriä. Valmiit MySQL-kyselyt ovat
[runbookissa](https://github.com/Opetushallitus/kielitutkintorekisteri/blob/main/scripts/yki-historia-migration.md)
kohdassa "Source export completeness".

## 3. Vienti Solkista S3:een

Viennit ovat tuotantotilin S3-säiliössä `kitu-yki-historia-upload-prod`. Solkin ylläpidolla ei
ole sinne tunnuksia, joten lähettäjä saa osoitteen, johon voi ladata yhden tiedoston.

1. Luo osoite **omalla koneellasi** repon juuressa (tarvitset profiilin `oph-ktr-prod`, ks.
   [Operations](./operations.md)). Käytä nimeä, joka kertoo sisällön, äläkä vanhan viennin nimeä:

   ```shell
   (cd infra && npm ci)
   aws sso login --profile oph-ktr-prod
   ./scripts/yki_historia_upload_presign.sh --key yki-historia-2027-01.csv --ttl 28800
   ```

2. Lähetä skriptin tulostama `curl --upload-file` -komento viennin tekijälle. Osoite on kuin
   salasana: kuka tahansa sen saanut voi kirjoittaa kyseiseen tiedostoon.
3. Tarkista CloudShellissä, että tiedosto tuli perille ja sen koko on uskottava:

   ```shell
   aws s3 ls s3://kitu-yki-historia-upload-prod/ --human-readable
   ```

**Sovi lataukselle aika.** Osoite allekirjoitetaan SSO-istuntosi väliaikaisilla tunnuksilla, ja
se lakkaa toimimasta, kun ne vanhenevat, vaikka `--ttl` olisi pidempi. Skriptin oletusarvoa,
seitsemää vuorokautta, ei siis käytännössä saavuteta. Luo osoite samana päivänä, kun vienti ladataan.

Säiliötä ei hallita CDK:lla, eikä se poista vanhoja vientejä itse. Kun viennin käsittely on valmis,
sovi Opetushallituksen kanssa, milloin tiedosto poistetaan. Säiliö on versioitu, joten
myös vanhat versiot on poistettava.

## 4. CloudShell

CloudShell on AWS-konsolissa selaimessa toimiva komentorivi. Se sopii tuotantoajoihin, koska

- data ei poistu AWS:stä
- komennot toimivat konsoliin kirjautuneen käyttäjän oikeuksilla, eikä avaimia tarvitse luoda
- Python 3, boto3, AWS CLI, `jq`, `git` ja `tmux` ovat valmiiksi asennettuina.

Tietokantaan ei ole CloudShellistä suoraa verkkoyhteyttä, joten `psql` ei toimi. Skriptit
käyttävät RDS Data API:a, joka on tavallinen AWS-kutsu (`aws rds-data`).

### Avaa ja tarkista tili

1. Kirjaudu portaalissa `https://oph-aws-sso.awsapps.com/start` oikean ympäristön tilille.
2. Valitse alueeksi **Europe (Ireland) eu-west-1**. CloudShellillä on jokaisella alueella oma kotihakemisto.
3. Avaa CloudShell konsolin yläpalkin kuvakkeesta tai hakukentästä.
4. Tarkista aina ensin, missä olet. Tuotannon numero on `515966535475`:

   ```shell
   aws sts get-caller-identity --query Account --output text
   ```

### Rajat, jotka vaikuttavat työhön

| Raja                                                                       | Mitä siitä seuraa                                                                                   |
| -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| Istunto päättyy, kun näppäimistöön tai hiireen ei kosketa 20–30 minuuttiin | Käynnissä oleva skripti ei ole käyttöä. Käy välillä painamassa jotain. `tmux` ei auta tähän.        |
| Istunto päättyy viimeistään noin 12 tunnin kuluttua                        | Pitkä ajo on voitava jatkaa.                                                                        |
| Vain kotihakemisto säilyy, 1 Gt aluetta kohden                             | Pidä skriptit ja raportit kotihakemiston alla. Lue vienti suoraan `s3://`-polusta, älä kopioi sitä. |
| Kotihakemisto poistetaan, kun alueella ei ole ollut istuntoa 120 päivään   | Raportti ei ole arkisto. Kirjaa määrät tikettiin.                                                   |
| Ympäristömuuttujat katoavat istunnon mukana                                | Hae ARN:t ja tunnukset uudelleen.                                                                   |

### Hae skriptit

Repo on julkinen, joten skriptit saa suoraan GitHubista. Käytä commitin tunnistetta, älä haaran
nimeä: silloin tiedät tarkalleen, mitä ajoit, ja keskenään riippuvat skriptit ovat samaa versiota.

```shell
REF=<commit>
mkdir -p ~/yki-vienti && cd ~/yki-vienti
for f in duckdb_session.sh yki_puuttuvat_suoritukset.py; do
  curl -fsSLO "https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/${REF}/scripts/${f}"
done
```

Oma syötetiedosto, esimerkiksi lista oppijanumeroista, ladataan valikosta **Actions → Upload
file**. Samassa valikossa on myös **Download file**, mutta sillä ei haeta henkilötietoja omalle koneelle.

### Yhteys tietokantaan

Data API tarvitsee klusterin ja tunnussalaisuuden ARN:t. Osa skripteistä hakee ne itse, muille
ne annetaan:

```shell
export CLUSTER_ARN=$(aws rds describe-db-clusters \
  --query "DBClusters[?DatabaseName=='kios'].DBClusterArn" --output text)
export SECRET_ARN=$(aws secretsmanager list-secrets \
  --query "SecretList[?contains(Name,'DbStackSecret')].ARN" --output text)

aws rds-data execute-statement --resource-arn "$CLUSTER_ARN" --secret-arn "$SECRET_ARN" \
  --database kios --sql "SELECT count(DISTINCT solki_id) FROM yki_suoritus"
```

`DbStackSecret` on pääkäyttäjän tunnus, jolla voi myös muuttaa ja poistaa. Tietokanta ei
estä virhettä puolestasi.

### Salaisuudet

Älä kirjoita salaisuutta komentoriville, koska se jää komentohistoriaan. Lue se muuttujaan:

```shell
read -r -p "client id: " KITU_CLIENT_ID
read -r -s -p "client secret: " KITU_CLIENT_SECRET; echo
export KITU_CLIENT_ID KITU_CLIENT_SECRET
```

Jos asetat arvon käsin, käytä yksinkertaisia lainausmerkkejä. Kaksinkertaisissa komentotulkki
tulkitsee `$`-merkin, ja kirjautuminen epäonnistuu virheeseen `invalid_client`.

### Claude Code

Claudelle ei anneta pääsyä tuotantoon. Pyydä sitä kirjoittamaan skripti tai kysely, aja se itse
CloudShellissä ja anna Claudelle takaisin vain lukumääriä:

> Write a DuckDB query against the view `raw` of `scripts/duckdb_session.sh` that shows, per exam
> year, how many rows have no grades at all. I'll run it in CloudShell and paste the counts here.
> The result must not contain personal data.

## 5. Aineiston tutkiminen DuckDB:llä

DuckDB lukee CSV:n suoraan S3:sta ja antaa kysellä sitä SQL:llä. Skripti asentaa sen tarvittaessa
ja nimeää sarakkeet:

```shell
bash duckdb_session.sh s3://kitu-yki-historia-upload-prod/<avain>.csv
```

Käytössä on kaksi näkymää. `raw` on siistitty: välilyönnit on poistettu ja `\N` on `NULL`. Laske
aina siitä. `raw_verbatim` on tiedosto sellaisenaan. `.quit` lopettaa.

```sql
-- Rivit vuosittain. Vertaa Solkista saatuihin kokonaismääriin.
SELECT left(tutkintopaiva, 4) AS vuosi, count(*) AS rivit,
       count(*) FILTER (WHERE suorittajan_oid IS NULL) AS ilman_oppijanumeroa
FROM raw GROUP BY 1 ORDER BY 1;

-- Koodiarvot: M/N/E, PT/KT/YT ja kielikoodit. Outo arvo kertoo muuttuneesta sarakejärjestyksestä.
SELECT sukupuoli, count(*) FROM raw GROUP BY 1 ORDER BY 2 DESC;
SELECT tutkintotaso, count(*) FROM raw GROUP BY 1 ORDER BY 2 DESC;
SELECT tutkintokieli, count(*) FROM raw GROUP BY 1 ORDER BY 2 DESC;

-- Päivämäärät, joita ei voi jäsentää. Pitäisi olla 0.
SELECT count(*) FROM raw
WHERE tutkintopaiva IS NOT NULL AND TRY_CAST(tutkintopaiva AS DATE) IS NULL;

-- Sama suoritus monella rivillä.
SELECT count(*) FROM (SELECT suoritus_id FROM raw GROUP BY 1 HAVING count(*) > 1);
```

Jos sarakkeita ei ole 30 tai arvot ovat väärissä sarakkeissa, lopeta tähän ja pyydä uusi vienti.
Kaikki muut skriptit olettavat saman muodon.

## 6. Vertailu tietokantaan

`yki_puuttuvat_suoritukset.py` kertoo, mitkä viennin suoritukset puuttuvat rekisteristä. Se tekee
tietokantaan vain `SELECT`-kyselyjä, joten sen voi ajaa milloin vain:

```shell
python3 yki_puuttuvat_suoritukset.py \
  --source s3://kitu-yki-historia-upload-prod/<avain>.csv \
  --tutkintopaiva-before 2026-04-01 --out puuttuvat.csv
```

Suoritus puuttuu, jos sen `solki_id`:tä ei ole rekisterissä **eikä** karanteenissa. Puuttuvien
rivit tulevat tiedostoon `puuttuvat.csv` samassa muodossa kuin viennissä, joten sen voi avata
`duckdb_session.sh`:lla. Ruudulle tulee täsmäytys, jossa on vain lukumääriä:

```
vuosi  viennissä  kitussa  ero  puuttuu  karanteenissa  vuosi_eri_kitussa  vuosi_eri_viennissä  vain_kitussa
-----  ---------  -------  ---  -------  -------------  -----------------  -------------------  ------------
2022           2        0    2        2              0                  0                    0             0
2023           2        1    1        1              0                  0                    0             0
yht.           4        1    3        3              0                  0                    0             0
```

Luvut vastaavat Kielitutkintorekisterin YKI-tilastosivua: jokaisesta suorituksesta lasketaan
viimeisin versio. Jokainen ero selittyy taulukon sarakkeilla:

`ero = puuttuu + karanteenissa + vuosi_eri_kitussa − vuosi_eri_viennissä − vain_kitussa`

Toinen taulukko jakaa puuttuvat syyn mukaan. **Ilman oppijanumeroa** olevat eivät voi tulla
rajapinnasta. **Ilman arvosanoja** olevat rajapinta hylkää, koska suorituksella ei ole yhtään
osakoetta. **Muut** on se ryhmä, jota kannattaa selvittää: niiden olisi pitänyt tulla.

**Rajaa tutkintopäivällä.** Tuoreet suoritukset puuttuvat usein vain siksi, ettei Solki ole vielä
lähettänyt niitä. Ne tulevat tavallista reittiä.

## 7. Puuttuvien suoritusten siirto

`yki_puuttuvien_siirto.sh` tekee osion 6 vertailun ja siirtää sen jälkeen puuttuvat. Se kysyy
vahvistuksen ennen kumpaakin kirjoitusta.

### Ennen ajoa

- [ ] Osion 5 tarkistukset on tehty, ja puuttuvien määrä on uskottava.
- [ ] Opetushallitus on hyväksynyt siirron. Oppijanumerolliset suoritukset lähtevät
      KOSKI-järjestelmään, josta ne näkyvät kansalaiselle Oma Opintopolussa.
- [ ] Rajapinnan OAuth2-tunnukset ovat voimassa ja niillä on oikeus `YKI_TALLENNUS`.
- [ ] Aurorasta on otettu tilannekuva: **RDS → Databases → klusteri → Actions → Take snapshot**.
      Se ei peru KOSKI-järjestelmään ehtineitä suorituksia.

### Ajo

```shell
REF=<commit>
mkdir -p ~/yki-puuttuvat && cd ~/yki-puuttuvat
for f in yki_puuttuvien_siirto.sh yki_puuttuvat_suoritukset.py migrate_yki_historia.py \
    load_yki_historia_siirtymattomat.py; do
  curl -fsSLO "https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/${REF}/scripts/${f}"
done
bash yki_puuttuvien_siirto.sh s3://kitu-yki-historia-upload-prod/<avain>.csv 2026-04-01
```

| Vaihe                 | Mitä tapahtuu                                                                                      | Kirjoittaa            |
| --------------------- | -------------------------------------------------------------------------------------------------- | --------------------- |
| 1. Valmistelu         | Tarkistaa, että tili on tuotanto ja kaikki skriptit ovat hakemistossa. Hakee ARN:t.                |                       |
| 2. Puuttuvien valinta | Osion 6 vertailu                                                                                   |                       |
| 3. Kuivaharjoitus     | Muuntaa rivit rajapinnan muotoon ja laskee, montako kelpaa                                         |                       |
| 4. Vahvistus          | Kysyy luvan ja OAuth2-tunnukset                                                                    |                       |
| 5. Lähetys            | Lähettää oppijanumerolliset polkuun `POST /yki/api/suoritus`                                       | **rekisteriin**       |
| 6. Karanteeni         | Näyttää siirtymättä jääneiden syyt, kysyy luvan ja tallentaa ne tauluun `yki_historia_siirtymaton` | **karanteenitauluun** |
| 7. Yhteenveto         | Tulostaa lähetettyjen ja karanteeniin jääneiden määrät                                             |                       |

Rivit lähetetään rajapinnan kautta eikä suoraan tietokantaan, jotta validointi, versiointi ja
siirrot muihin järjestelmiin toimivat kuten Solkin omassa lähetyksessä.

Jos ajo katkeaa tai osa riveistä epäonnistuu ohimenevästi (esimerkiksi HTTP 500), aja sama komento
uudelleen. Skripti laskee puuttuvat aina tietokannan sen hetken tilasta, joten jo siirretyt eivät tule mukaan.

### Karanteenista rekisteriin

Karanteenitaulu ei ole osa rekisteriä: sovellus ei lue sitä, eikä siitä lähde mitään
mihinkään. Rivillä on lähdetiedot sellaisenaan sekä `syy` ja `syyluokka`:

```sql
SELECT left(tutkintopaiva, 4) AS vuosi, syyluokka::text, count(*)
FROM yki_historia_siirtymaton GROUP BY 1, 2 ORDER BY 1, 2;
```

Oppijanumerottomat rivit siirretään rekisteriin Flyway-migraatiolla.

- **Uusi vienti tarvitsee uuden migraation.** Skriptin loppuviesti puhuu V133:sta, mutta se on jo
  ajettu eikä käynnisty uudelleen. Ota se malliksi ja anna seuraava vapaa numero. Testin mallina on
  `YkiPuuttuvienSiirtoMigraatioTest`.
- **Mergeä migraatio vasta ajon jälkeen.** Migraatio ajetaan kerran, seuraavassa deployssa. Jos
  karanteeni on silloin tyhjä tai kesken, loput jäävät siirtymättä.
- **Käytä `pg_input_is_valid`-funktiota, älä pelkkää castia.** Yksikin virheellinen päivämäärä
  kaataisi koko migraation ja samalla deployn.

Ilman oppijanumeroa siirretty suoritus näkyy virkailijalle ja tilastoissa, mutta sitä ei lähetetä
KOSKI-järjestelmään eikä KIOSiin. Virkailija voi myöhemmin antaa sille oppijanumeron tietosivulla.

### Lopuksi

1. Aja osion 6 vertailu uudelleen. Puuttuvia ei pitäisi enää olla.
2. Kirjaa tikettiin viennin nimi, commit ja lukumäärät.
3. Poista työhakemisto: `rm -r ~/yki-puuttuvat`. Sen tiedostoissa on henkilötietoja.

## 8. Oman skriptin kirjoittaminen

Seuraava tarve on harvoin täsmälleen sama kuin edellinen. Lyhin hyvä malli on
[`yki_oppijanumeroiden_poisto.py`](https://github.com/Opetushallitus/kielitutkintorekisteri/blob/main/scripts/yki_oppijanumeroiden_poisto.py).
Skriptin runko on aina samanlainen:

```python
import argparse
import os

import boto3

TUOTANTOTILI = "515966535475"

p = argparse.ArgumentParser()
p.add_argument("--kirjoita", action="store_true")
p.add_argument("--limit", type=int)
p.add_argument("--confirm-prod", action="store_true")
args = p.parse_args()

cluster_arn = os.environ["CLUSTER_ARN"]
if args.kirjoita and f":{TUOTANTOTILI}:" in cluster_arn and not args.confirm_prod:
    p.error("tuotannossa --kirjoita vaatii myös valitsimen --confirm-prod")

client = boto3.client("rds-data", region_name="eu-west-1")
vastaus = client.execute_statement(
    resourceArn=cluster_arn,
    secretArn=os.environ["SECRET_ARN"],
    database="kios",
    sql="SELECT count(*) FROM yki_suoritus WHERE solki_id = :id",
    parameters=[{"name": "id", "value": {"longValue": 900001}}],
)
print(vastaus["records"][0][0]["longValue"])
```

| Sääntö                                                              | Miksi                                                         |
| ------------------------------------------------------------------- | ------------------------------------------------------------- |
| Oletus on kuivaharjoitus, ja kirjoittaminen vaatii valitsimen       | Vahingossa ajettu komento ei muuta mitään.                    |
| Tuotanto vaatii lisäksi valitsimen `--confirm-prod`                 | Untuvalla kokeiltu komento ei toimi sellaisenaan tuotannossa. |
| `--limit` rajaa kirjoitettavat                                      | Ensin viisi riviä ja tarkistus, sitten loput.                 |
| Uudelleenajo on turvallinen (`ON CONFLICT`, valinta kannan tilasta) | Istunto katkeaa ennemmin tai myöhemmin.                       |
| Arvot annetaan parametreina, ei liitetä SQL-tekstiin                | Nimessä voi olla heittomerkki.                                |
| Vain Pythonin vakiokirjasto ja boto3                                | Mitään ei tarvitse asentaa.                                   |
| Ruudulle vain lukumääriä ja tunnisteita                             | Tulosteen voi liittää tikettiin.                              |
| Suuri tulos haetaan osissa                                          | Data API palauttaa kerralla enintään 1 Mt.                    |

**Skripti vai eräajo?** Jos työ kutsuu KOSKI-järjestelmää tai muuttaa suorituksia sovelluksen säännöillä,
älä toista logiikkaa skriptissä. Oppijanumeroiden poisto toimii niin, että skripti vain lisää
oppijanumerot jonotauluun ja varsinaisen työn tekee sovelluksen eräajo, joka käynnistetään
db-schedulerin käyttöliittymästä. Silloin tunnuksia ei tarvita ja muutokset päätyvät auditlokiin.

Vie skripti repoon hakemistoon `scripts/` ja katselmoi se PR:nä ennen tuotantoajoa. Kokeile se
ensin untuvalla ja QA:lla.

## 9. Harjoittele omalla koneella

Repossa on neljän keksityn rivin vienti `docs/perehdytys/esimerkit/yki-historia-vienti.csv`. Sillä
voi kokeilla skriptejä ilman AWS-tunnuksia. Tarvitset Python 3:n, ja `duckdb_session.sh`
asentaa DuckDB:n, jos sitä ei ole. Aja repon juuressa:

```shell
./scripts/duckdb_session.sh docs/perehdytys/esimerkit/yki-historia-vienti.csv
```

1. Aja osion 5 ensimmäinen kysely. Vuodella 2022 on kaksi riviä, joista yhdeltä puuttuu
   oppijanumero, ja vuodella 2023 kaksi riviä.
2. Vertaa näkymiä: `SELECT hetu, sukunimi FROM raw;` ja `SELECT hetu, sukunimi FROM raw_verbatim;`.
   Lopeta komennolla `.quit`.

Kuivaharjoittele sitten siirto. `--dry-run` ei ota yhteyttä mihinkään:

```shell
HAKEMISTO=$(mktemp -d)
python3 scripts/migrate_yki_historia.py --dry-run \
  --source docs/perehdytys/esimerkit/yki-historia-vienti.csv \
  --out "$HAKEMISTO/raportti.jsonl" --failed-out "$HAKEMISTO/siirtymatta.csv"
cat "$HAKEMISTO/raportti.jsonl"
```

Kaksi riviä kelpaa (`dry-run`), yhdeltä puuttuu oppijanumero (`unresolved`) ja yhdeltä kaikki
arvosanat (`skipped`). Katso lopuksi, miten kaksi siirtymätöntä luokiteltaisiin karanteeniin:

```shell
python3 scripts/load_yki_historia_siirtymattomat.py --dry-run \
  --source "$HAKEMISTO/siirtymatta.csv" --lahdetiedosto yki-historia-vienti.csv
```

Tulosteessa on `ei_oppijanumeroa: 1` ja `paikallinen_validointi: 1`. Lopussa on myös
esimerkkirivi kaikkine tietoineen. Oikealla aineistolla siinä on henkilötietoja, joten
älä liitä sitä mihinkään.

## 10. Kun jokin menee vikaan

| Oire                                                       | Syy ja korjaus                                                                          |
| ---------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `AccessDenied` tai tiedostoa ei löydy S3:sta               | Väärä tili. Tarkista `aws sts get-caller-identity`.                                     |
| Klusteria tai salaisuutta ei löydy, `CLUSTER_ARN` on tyhjä | Väärä alue tai uusi istunto. Vaihda alueeksi `eu-west-1` ja hae ARN:t uudelleen.        |
| Skriptejä ei löydy, vaikka hait ne eilen                   | CloudShell on auki eri alueella, tai tiedostot olivat kotihakemiston ulkopuolella.      |
| Viennin tekijä saa latauksesta vastauksen 403              | Osoite on vanhentunut. Luo uusi.                                                        |
| `erotinta ei tunnistettu`                                  | Ensimmäisellä rivillä ei ole 30:tä saraketta. Tarkista vienti `raw_verbatim`-näkymästä. |
| `invalid_client`                                           | Tunnus tai salaisuus on väärä tai vanhentunut, tai `$`-merkki katosi lainausmerkeissä.  |
| Rivi saa rajapinnasta vastauksen 400                       | Raportin kenttä `response` kertoo hylätyn kentän. Korjaus tehdään yleensä Solkissa.     |
| Istunto katkesi kesken ajon                                | Avaa CloudShell, siirry samaan hakemistoon ja aja sama komento uudelleen.               |

## 11. Lisälukemista

- [`scripts/yki-historia-migration.md`](https://github.com/Opetushallitus/kielitutkintorekisteri/blob/main/scripts/yki-historia-migration.md):
  runbook, jossa ovat aiemmat siirrot, kaikki valitsimet ja sarakkeiden muunnos JSONiksi. Osa sen
  poluista ja näkymistä on jo poistettu, ks. runbookin kohta "Tila 14.10.2026".
- [Operations](./operations.md): tilit, profiilit ja yksittäiset tietokantakyselyt Query editorissa
- [YKI-suoritukset](./yki-suoritukset.md): mitä suoritukselle tapahtuu rekisterissä
- [AWS CloudShell: limits](https://docs.aws.amazon.com/cloudshell/latest/userguide/limits.html)

Skriptit ovat hakemistossa `scripts/`:

| Skripti                                 | Mitä se tekee                                                  | Kirjoittaa                  |
| --------------------------------------- | -------------------------------------------------------------- | --------------------------- |
| `yki_historia_upload_presign.sh`        | Luo latausosoitteen viennin tekijälle (omalla koneella)        |                             |
| `duckdb_session.sh`                     | Avaa viennin SQL-kyselyjä varten                               |                             |
| `yki_puuttuvat_suoritukset.py`          | Vertaa vientiä rekisteriin                                     |                             |
| `yki_historia_oppijanumerotarkistus.py` | Vertaa viennin nimiä oppijanumeroihin Oppijanumerorekisterissä |                             |
| `yki_puuttuvien_siirto.sh`              | Siirtää puuttuvat alusta loppuun, käyttää kahta seuraavaa      | rekisteriin ja karanteeniin |
| `migrate_yki_historia.py`               | Muuntaa rivit ja lähettää ne rajapintaan                       | rekisteriin                 |
| `load_yki_historia_siirtymattomat.py`   | Tallentaa siirtymättä jääneet                                  | karanteeniin                |
| `yki_oppijanumeroiden_poisto.py`        | Lisää epäluotettavat oppijanumerot eräajon jonoon              | jonotauluun                 |
