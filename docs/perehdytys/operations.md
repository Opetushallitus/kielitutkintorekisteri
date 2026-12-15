# Operations: hälytykset, päivitykset ja jatkuva ylläpito

_Päivitetty viimeksi 15.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

Tämä sivu poikkeaa sarjan muista sivuista: se on käsikirja. Ensin kerrotaan, mikä hoituu ilman
ihmistä. Sen jälkeen jokaiselle tavalliselle syylle tarttua ylläpitoon on oma osionsa, jossa on
vaiheet sekä AWS-konsolissa että Claude Codella.

| Agenda                             |
| ---------------------------------- |
| 1. Mikä hoituu itsestään           |
| 2. Ennen kuin aloitat              |
| 3. Hälytys Slackissa               |
| 4. Renovaten PR ei mergeydy        |
| 5. Tietokantakysely                |
| 6. Konfiguraation muutos           |
| 7. Pääsyloki: onko polkua kutsuttu |
| 8. Kokeile itse: eräajon vika      |
| Kysymykset                         |
| 9. Lisälukemista                   |

## 1. Mikä hoituu itsestään

[![Operations — mistä viat ja virheet näkee](../technical/kaaviot/operations-signaalit.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/operations-signaalit.svg)

| Mikä                            | Miten se hoituu                                                                                                                                                               |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Deploy                          | Mainiin yhdistetty muutos kulkee putkessa untuvalle, QA:lle ja tuotantoon. Ks. [Infra ja CI/CD](./infra-ja-cicd.md).                                                          |
| Riippuvuuspäivitykset           | Renovate avaa PR:n kolme päivää julkaisun jälkeen. Minor-, patch- ja actionien digest-päivitykset se lisää merge queueen itse, ja ne menevät tuotantoon.                      |
| Käyttöjärjestelmän paketit      | Jokainen imagen rakennus hakee uusimmat paketit.                                                                                                                              |
| Lambda-runtimet                 | Seuraavat `aws-cdk-lib`-kirjaston versiota, jonka Renovate päivittää.                                                                                                         |
| Varmuuskopiot                   | AWS Backup ottaa tietokannasta tilannekuvan päivittäin, viikoittain ja kuukausittain ja säilyttää ne viisi vuotta. Aurora palauttaa mihin tahansa hetkeen vuorokauden ajalta. |
| Eräajon kaatuminen              | Eräajo ajetaan uudelleen aikataulunsa mukaan. Jos syy oli ohimenevä, seuraava ajo onnistuu.                                                                                   |
| Integraatioiden uudelleenyritys | Epäonnistunut lähetys KOSKI-järjestelmään, KIOSiin ja Solkiin yritetään uudelleen seuraavalla ajolla.                                                                         |
| Datavirheet                     | KOSKI-järjestelmän hylkäämät suoritukset ja tuonnin virheet näkyvät etusivulla OPH:n virkailijalle, joka korjaa ne. Ne eivät hälytä.                                          |
| Hälytyksen päättyminen          | Alarm palaa tilaan `OK`, kun mittari palaa rajan alle. Hälytystä ei kuitata.                                                                                                  |
| Tietoturvatarkistukset          | CodeQL analysoi koodin PR:issä ja viikoittain, ECR skannaa jokaisen imagen ja AWS audit etsii viikoittain orvot stackit. Ne raportoivat, eivät korjaa.                        |

Ihmistä tarvitaan, kun

- Slackiin tulee hälytys (osio 3)
- Renovaten PR jää auki (osio 4)
- dataa pitää tarkistaa tai korjata tietokannasta (osio 5)
- asetusta, feature flagia tai salaisuutta pitää muuttaa (osio 6)
- joku kysyy, onko jotain polkua kutsuttu (osio 7).

## 2. Ennen kuin aloitat

### AWS-tilit

Kirjautuminen tapahtuu OPH:n AWS-portaalissa `https://oph-aws-sso.awsapps.com/start`. Valitse
tili ja rooli `AdministratorAccess`. Kaikki resurssit ovat alueella `eu-west-1` (Ireland), paitsi
Route53:n health checkit.

| Ympäristö | Tili           | CLI-profiili   | Osoite                                                   |
| --------- | -------------- | -------------- | -------------------------------------------------------- |
| untuva    | `682033502734` | `oph-ktr-dev`  | `https://virkailija.untuvaopintopolku.fi/kielitutkinnot` |
| QA        | `961341546901` | `oph-ktr-test` | `https://virkailija.testiopintopolku.fi/kielitutkinnot`  |
| tuotanto  | `515966535475` | `oph-ktr-prod` | `https://virkailija.opintopolku.fi/kielitutkinnot`       |
| Util      | `961341524988` | `oph-ktr-util` | ECR ja GitHub Actionsin roolit                           |

CLI-profiilit luodaan komennolla `./scripts/ensure_aws_profiles.sh`, ja istunto avataan
komennolla `aws sso login --profile oph-ktr-dev`.

### Claude Code

Käynnistä Claude Code repositorion juuressa, jolloin se lukee `CLAUDE.md`:n. Claude käyttää
AWS:ää samoilla CLI-profiileilla ja GitHubia `gh`-komennolla. Kerro Claudelle aina ympäristö ja
pyydä sitä näyttämään komento ennen kuin se kirjoittaa mitään ympäristöön.

**Untuva ja QA:** Claude saa selvittää ongelman itse. Avaa sille AWS-yhteys:

```shell
aws sso login --profile oph-ktr-dev    # untuva
aws sso login --profile oph-ktr-test   # QA
```

**Tuotanto:** älä anna Claudelle pääsyä tuotantoon, koska siellä on oikeita henkilötietoja.
Claude antaa ohjeet ja kyselyt, ja sinä ajat ne itse AWS-konsolissa:

1. Kerro Claudelle ongelma ja pyydä siltä kysely tai ohje, älä pyydä sitä ajamaan mitään.
2. Aja kysely itse AWS-konsolissa.
3. Tarkista, ettei tuloksessa ole salaisuuksia eikä henkilötietoja (henkilötunnuksia, nimiä,
   yhteystietoja). Poista ne tai rajaa kysely niin, että se palauttaa vain määriä ja
   tunnisteita.
4. Liitä tulos Claudelle, joka jatkaa selvitystä.

### Slack-kanavat

| Kanava                                   | Sisältö                                                           |
| ---------------------------------------- | ----------------------------------------------------------------- |
| `kielitutkintorekisteri-alerts`          | Tuotannon ja Util-tilin hälytykset ja ilmoitukset                 |
| `kielitutkintorekisteri-alerts-dev-test` | Untuvan ja QA:n hälytykset ja ilmoitukset                         |
| `kielitutkintorekisteri-yki-ilmoitukset` | Tuotannon YKI-suoritusilmoitukset ja arvioijarekisterin herätteet |

## 3. Hälytys Slackissa

### Mikä hälytti

Kanava kertoo, onko kyse tuotannosta, ja viestin tilinumero kertoo ympäristön.

| Alarm                        | Laukeaa, kun                                                | Ensimmäinen askel                                        |
| ---------------------------- | ----------------------------------------------------------- | -------------------------------------------------------- |
| `ErrorsAlarm`                | lokissa on vähintään 3 `ERROR`-riviä 5 minuutissa           | Lue virheet lokista (kysely A)                           |
| `WarningsAlarm`              | lokissa on vähintään 5 `WARN`-riviä 5 minuutissa            | Katso, mikä logger varoittaa (kysely B)                  |
| `LoadBalancer5xxAlarm`       | sovellus vastaa vähintään 4 kertaa 5xx-tilalla 5 minuutissa | Lue virheet lokista (kysely A)                           |
| `HealthCheckAlarm`           | julkinen osoite ei vastaa Route53 health checkiin           | Katso ECS:stä, onko task käynnissä ja onko deploy kesken |
| `CpuUtilization`             | servicen CPU-käyttö on vähintään 50 %                       | Katso, mikä eräajo tai polku oli silloin käynnissä       |
| `MemoryUtilization`          | servicen muistinkäyttö on vähintään 90 %                    | Käynnistä sovellus uudelleen, jos tilanne ei palaa       |
| `SendAuditLogsToKoskiErrors` | auditlokia KOSKI-järjestelmään välittävä Lambda epäonnistuu | Lue Lambdan loki                                         |

Kaikki Slackin viestit eivät ole hälytyksiä:

| Viesti                                                | Mitä tehdään                                                                                                               |
| ----------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| "YKI-suorituksia saapuu" ja yhteenveto                | Ei mitään. Tieto menee myös OPH:lle sähköpostilla.                                                                         |
| "YKI-arvioija on passivoitu oppijanumerorekisterissä" | Ei mitään. OPH:n virkailija saa saman sähköpostilla ja passivoi kaudet.                                                    |
| "Uusi YKI-arvioijahakemus odottaa tarkistusta"        | Ei mitään. Virkailija tarkistaa hakemukset.                                                                                |
| AWS Health                                            | Tee muutos ennen määräpäivää. Vanheneva Lambda-runtime tarkoittaa orpoa stackia: ks. [Infra ja CI/CD](./infra-ja-cicd.md). |
| ECR-skannaus                                          | Päivitä riippuvuus tai pohjaimage.                                                                                         |
| AWS Backup                                            | Onnistunut: ei mitään. Epäonnistunut: selvitä AWS Backup -konsolista.                                                      |
| Build tai AWS audit epäonnistui                       | Avaa ajo linkistä. Ks. [Infra ja CI/CD](./infra-ja-cicd.md).                                                               |

### AWS-konsolissa

1. Kirjaudu viestin tilille. Avaa **CloudWatch → Alarms** ja alarm. Kuvaajasta näkee, milloin
   raja ylittyi ja onko tilanne ohi.
2. Avaa **CloudWatch → Logs Insights**, valitse log group `KituService` ja aikaväliksi
   hälytyksen ympärys. Aja kysely A tai B alta.
3. Pinojälki kertoo luokan. Jos virhe tuli pyynnöstä, rivin `traceId`llä löytää koko pyynnön
   CloudWatchin traces-näkymästä (X-Ray). Sama tunniste näkyy käyttäjälle virhesivulla
   "Jäljitystunnisteena".
4. Jos logger on `com.github.kagkarlsson.scheduler.Scheduler`, eräajo kaatui. Avaa ympäristön
   `/db-scheduler`-sivu ja lue ajohistoriasta virheviesti.
5. `HealthCheckAlarm`issa avaa **ECS → Clusters → service**: välilehdeltä Tasks näkee, onko task
   käynnissä, ja Events-välilehdeltä, miksi se pysähtyi.

```
# Kysely A: viimeisimmät virheet pinojälkineen
fields @timestamp, log.logger, message, error.type, error.stack_trace, traceId
| filter log.level = "ERROR"
| sort @timestamp desc
| limit 20

# Kysely B: mikä logger tuottaa varoitukset
filter log.level = "WARN"
| stats count() by log.logger
| sort count() desc
```

### Claude Codella

Untuvassa ja QA:ssa Claude selvittää itse:

> Slackiin tuli `ErrorsAlarm` QA:sta tänään klo 14.05. Selvitä Logs Insightsilla log groupista
> `KituService` profiililla `oph-ktr-test`, mitkä virheet sen laukaisivat, ja kerro todennäköinen
> syy koodista. Älä muuta mitään.

Tuotannossa Claude antaa kyselyn, ja sinä ajat sen:

> Slackiin tuli `ErrorsAlarm` tuotannosta tänään klo 14.05. Älä käytä AWS:ää. Anna Logs Insights
> -kysely log groupille `KituService`, jolla näen hälytyksen laukaisseet virheet. Liitän tuloksen
> tähän, ja kerro sen jälkeen todennäköinen syy koodista.

### Mitä sitten

| Syy                                     | Toimi                                                                              |
| --------------------------------------- | ---------------------------------------------------------------------------------- |
| Ulkoinen järjestelmä ei vastannut       | Ei mitään, jos seuraava ajo onnistuu. Muuten ota yhteyttä järjestelmän ylläpitoon. |
| Bugi                                    | Korjaa PR:llä. Putki vie korjauksen tuotantoon.                                    |
| Kirjasto varoittaa aiheetta toistuvasti | Laske loggerin tasoa asetuksella `logging.level.<logger>=ERROR` (osio 6).          |
| Task jumissa tai muisti täynnä          | **ECS → service → Update service → Force new deployment** käynnistää uuden taskin. |

Kirjaa koodissa `WARN` tai `ERROR` vain silloin, kun kehittäjän pitää reagoida. Alarmit
laskevat rivejä tasosta, eivät sisällöstä.

## 4. Renovaten PR ei mergeydy

Renovaten avoimet PR:t näkyvät GitHubissa, ja Renovaten "Dependency Dashboard" -issue listaa
kaikki odottavat päivitykset.

| Mitä PR:ssä näkyy                                                                            | Syy                                                      | Toimi                                                                                                                                                                                                               |
| -------------------------------------------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Kaikki tarkistukset vihreät, ei automergeä                                                   | Iso päivitys (major), joita ei yhdistetä automaattisesti | Lue julkaisutiedot, korjaa koodi tarvittaessa samaan haaraan ja valitse **Merge when ready**.                                                                                                                       |
| Punainen tarkistus, esimerkiksi `Server tests` tai `Check code formatting`                   | Päivitys rikkoo jotain                                   | Lue tarkistuksen loki, korjaa samaan haaraan tai sulje PR, jos päivitystä ei voi vielä ottaa.                                                                                                                       |
| `Infra lockfile in sync` ja `renovate/artifacts` punaisia, vain `infra/package.json` muuttui | Renovate ei osaa päivittää lockia `aws-cdk-lib`ille      | Päivitä lock haarassa: `gh pr checkout <numero>`, `cd infra && npm install`, commit ja push.                                                                                                                        |
| Kotlin-päivityksessä `Analyze (java-kotlin)` on punainen: `Kotlin version … is too recent`   | CodeQL ei vielä tue uutta Kotlin-versiota                | Odota. Kotlin-päivitys jää yleensä viikoiksi odottamaan, että CodeQL tukee versiota. Kun Renovate on vienyt mainiin uuden `github/codeql-action`in, valitse PR:n rebase-ruutu, jolloin tarkistus ajetaan uudelleen. |
| PR poistui merge queuesta                                                                    | Jonon ajo epäonnistui                                    | Katso jonon ajon loki. Jos vika oli satunnainen, lisää PR uudelleen jonoon (**Merge when ready**).                                                                                                                  |
| Ristiriita mainin kanssa                                                                     | Toinen päivitys muutti samaa tiedostoa                   | Ei mitään: Renovate päivittää haaran itse. Jos haaraan on tehty käsin committeja, valitse PR:n rebase-ruutu.                                                                                                        |

Kun haaraan tehdään käsin commit, Renovate ei enää päivitä sitä itse.

### GitHubissa

1. Avaa PR ja sen **Checks**-välilehti. Punaisen tarkistuksen loki kertoo syyn.
2. Korjaa haarassa paikallisesti (`gh pr checkout <numero>`) ja aja `./mvnw test` tai
   `./scripts/check-formatting.sh` sen mukaan, mikä kaatui.
3. Pushaa haaraan ja valitse **Merge when ready**.

### Claude Codella

> Renovaten PR #1234 ei mergeydy. Selvitä `gh`:lla, mikä tarkistus kaatuu ja miksi. Korjaa vika
> PR:n haaraan ja aja vastaavat tarkistukset paikallisesti, mutta älä pushaa ennen kuin olen
> katsonut muutoksen.

> Käy läpi Renovaten avoimet PR:t ja kerro jokaisesta, miksi se on yhä auki.

## 5. Tietokantakysely

Tietokanta on Aurora PostgreSQL, ja sen nimi on joka ympäristössä `kios`. Kehittäjän koneelta ei
ole verkkoyhteyttä tietokantaan, joten kyselyt kulkevat RDS Data API:n kautta: konsolissa Query
editorilla ja komentorivillä `aws rds-data`-komennolla. Taulut on kuvattu
[tietokantadokumentaatiossa](../db/).

Lukemiseen on joka ympäristössä käsin luotu tunnus `readonly_user`, jolla ei voi muuttaa
mitään. Muutoksiin tarvittavat pääkäyttäjän tunnukset ovat Secrets Managerissa salaisuudessa,
jonka nimessä on `DbStackSecret`.

### AWS-konsolissa

1. Kirjaudu ympäristön tilille ja avaa **RDS → Query editor**.
2. Valitse klusteri ja tunnus:
   - Lukemiseen valitse **Database username** -valikosta `readonly_user`.
   - Muutoksiin tarvitset pääkäyttäjän tunnukset. Avaa toisessa välilehdessä **Secrets Manager**,
     avaa salaisuus, jonka nimi alkaa `DbStackSecret` (esimerkiksi `DbStackSecretXXXXXX`), ja
     kopioi sen **Secret ARN**. Valitse Query editorin **Database username** -valikosta
     **Connect with a Secrets Manager ARN** ja liitä ARN kenttään **Secrets manager ARN**.
3. Kirjoita tietokannan nimeksi `kios`.
4. Kirjoita kysely ja valitse **Run**.

Query editor tallentaa muutoksen heti, eikä sitä voi perua. Aja ensin `SELECT`
samalla `WHERE`-ehdolla ja tarkista rivien määrä. Jos sama korjaus tarvitaan kaikissa
ympäristöissä tai se koskee monta riviä, tee se Flyway-migraationa PR:llä.

### Claude Codella

Query editor hakee valikon tunnukset Secrets Managerista, joten untuvassa ja QA:ssa Claude voi
käyttää samaa `readonly_user`-tunnusta Data API:n kautta.

> Laske QA:n tietokannasta, montako YKI-suoritusta on tullut tilaan `ARVIOITU` tällä viikolla.
> Käytä RDS Data API:a profiililla `oph-ktr-test` ja tunnuksen `readonly_user` salaisuutta. Vain
> `SELECT`.

Tuotannossa pyydä Claudelta pelkkä SQL ja aja se itse Query editorissa:

> Kirjoita SQL-kysely, joka laskee tuotannon tietokannasta, montako YKI-suoritusta on tullut
> tilaan `ARVIOITU` tällä viikolla. Älä käytä AWS:ää. Kysely saa palauttaa vain määriä.

### Muista versiot

YKI- ja VKT-suorituksista tallennetaan jokainen saapunut versio omaksi rivikseen. Hae
viimeisin versio, muuten sama suoritus lasketaan monta kertaa:

```sql
SELECT DISTINCT ON (solki_id) solki_id, tutkintokieli, tutkintotaso, arviointitila, last_modified
FROM yki_suoritus
ORDER BY solki_id, last_modified DESC, id DESC;
```

## 6. Konfiguraation muutos

| Mitä muutetaan                                                | Missä                                                                                                    | Miten tulee voimaan                                      |
| ------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| Sovelluksen asetus, feature flag tai eräajon aikataulu        | `server/src/main/resources/application.properties` (kaikki) ja `application-{untuva,qa,prod}.properties` | PR → main → putki deployaa ympäristöt järjestyksessä     |
| Salaisuus (tunnus, salasana, token)                           | Secrets Manager, ympäristön tilillä                                                                      | Uusi task: **Force new deployment**                      |
| Infra: Slack-kanava, alarmin raja, sähköpostin vastaanottajat | `infra/lib/accounts.ts` ja `infra/lib/*-stack.ts`                                                        | PR, jossa on jokaisen ympäristön CDK-diff → main → putki |
| Käyttöliittymän teksti tai ohjelinkki                         | Tolgee                                                                                                   | Etusivu → Ylläpito → **Tyhjennä käännösvälimuisti**      |

Ympäristön oma tiedosto voittaa yhteisen. Feature flagit ovat tavallisia asetuksia, esimerkiksi
`kitu.yki.arvioijarekisteri.integraatio.enabled=true`. Eräajon aikataulu on muotoa
`DAILY|04:00`, `FIXED_DELAY|900s` tai cron (`0 0 7 ? * MON`).

### Asetus tai feature flag

1. Muuta ympäristön tiedostoa, esimerkiksi `application-qa.properties`.
2. Avaa PR ja yhdistä se. Putki vie saman version untuvalle, QA:lle ja tuotantoon.
3. Tarkista ympäristössä, että muutos näkyy.

> Ota QA:ssa käyttöön `kitu.yki.arvioijarekisteri.integraatio.enabled`. Muuta
> `application-qa.properties`, kerro mitä flag ohjaa ja avaa PR.

### Salaisuus AWS-konsolissa

1. Avaa ympäristön tilillä **Secrets Manager** ja salaisuus (`kielitesti-token`,
   `palvelukayttaja-password`, `palvelukayttaja-oauth-password`, `yki-api-user` tai
   `yki-api-password`).
2. **Retrieve secret value → Edit**, vaihda arvo ja tallenna.
3. Avaa **ECS → Clusters → service → Update service**, valitse **Force new deployment** ja
   päivitä. Task lukee salaisuudet käynnistyessään.

Älä muuta ECS-taskin ympäristömuuttujia tai muita CDK:n luomia resursseja konsolissa: seuraava
deploy palauttaa ne koodin mukaisiksi.

## 7. Pääsyloki: onko polkua kutsuttu

Sovellus kirjaa jokaisesta pyynnöstä rivin log groupiin `KituService`, paitsi health checkistä.
Rivit säilyvät kaksi vuotta.

| Kenttä                      | Sisältö                                                              |
| --------------------------- | -------------------------------------------------------------------- |
| `url.path`                  | Polku etuliitteineen, esimerkiksi `/kielitutkinnot/yki/api/suoritus` |
| `url.query`                 | Vain kyselyparametrien nimet, esimerkiksi `search=*&page=*`          |
| `http.request.method`       | `GET`, `POST`, …                                                     |
| `http.response.status_code` | Vastauksen tila                                                      |
| `user_agent.original`       | Kutsujan user agent                                                  |
| `traceId`                   | Pyynnön trace                                                        |

Rivillä ei ole kutsujan tunnusta. Sen, kuka virkailija katsoi tai muutti henkilön tietoja,
näkee auditlokista (log group `KituServiceAudit`). Pyyntö, jonka Opintopolun nginx hylkäsi, ei
näy lokissa lainkaan.

### AWS-konsolissa

1. Avaa ympäristön tilillä **CloudWatch → Logs Insights** ja valitse log group `KituService`.
2. Valitse aikaväli. Kysely laskutetaan luetun datan mukaan, joten älä valitse pidempää kuin
   tarvitset.
3. Aja kysely ja vaihda polku:

```
# Kutsujen määrä päivittäin ja tiloittain
filter url.path like "/kielitutkinnot/api/vkt/kios"
| stats count() by bin(1d), http.request.method, http.response.status_code

# Viimeisimmät kutsut
fields @timestamp, http.request.method, url.path, http.response.status_code, user_agent.original
| filter url.path like "/kielitutkinnot/api/vkt/kios"
| sort @timestamp desc
| limit 50
```

### Claude Codella

Untuvassa ja QA:ssa:

> Onko QA:ssa kutsuttu polkua `/kielitutkinnot/api/vkt/kios` viimeisen 30 päivän aikana? Käytä
> Logs Insightsia log groupissa `KituService` profiililla `oph-ktr-test` ja kerro määrät
> päivittäin, metodeittain ja tilakoodeittain.

Tuotannossa:

> Haluan tietää, onko tuotannossa kutsuttu polkua `/kielitutkinnot/api/vkt/kios` viimeisen 30
> päivän aikana. Älä käytä AWS:ää. Anna Logs Insights -kysely, joka laskee kutsut päivittäin,
> metodeittain ja tilakoodeittain. Liitän tuloksen tähän.

## 8. Kokeile itse: eräajon vika

Harjoitus ajetaan paikallisesti ilman AWS-tunnuksia. Siinä eräajo kaatuu, koska ulkoinen
järjestelmä ei vastaa, ja sama virhe etsitään samoista paikoista kuin hälytyksen jälkeen. Lopuksi
vika korjataan.

### Käynnistys

Sovellus käynnistetään ilman `humanlog`ia, jotta loki näkyy samassa JSON-muodossa kuin
CloudWatchissa:

```shell
docker compose up -d db jaeger localstack

cd server
KITU_KOTOUTUMISKOULUTUS_KOEALUSTA_BASEURL=http://localhost:9999 \
KITU_KOTOUTUMISKOULUTUS_KOEALUSTA_SCHEDULING_IMPORT_SCHEDULE='0 0 0 29 2 ?' \
  ../scripts/start_offline_dev.sh ./mvnw spring-boot:run | tee /tmp/kitu.log
```

Jaeger kerää tracet ja LocalStack tarjoaa S3:n, josta etusivun kotoutumiskoulutuksen kortti
laskee tehtäväpaketit. Ensimmäinen asetus ohjaa Koealustan haun porttiin, jossa ei vielä ole
mitään. Toinen antaa eräajolle aikataulun, jotta sen voi käynnistää käsin.

Avaa `http://localhost:8080/kielitutkinnot` ja valitse testikirjautumissivulta käyttäjä.

### Eräajo kaatuu

Avaa valikosta "Eräajojen hallinta" ja käynnistä ajo "Hae kotoutumiskoulutuksen kielitaidon
päättötestit" (Run now). Etsi virhe:

- **Eräajojen hallinta:** ajon historiassa on epäonnistunut ajo ja virhe
  `ResourceAccessException: … Connect to http://localhost:9999 failed: Connection refused`.
- **Etusivu:** Ylläpito-kortin rivillä "Eräajot virhetilassa" on 1. Luku päivittyy minuutin
  viiveellä.
- **Loki:** toisessa ikkunassa

  ```shell
  grep '^{' /tmp/kitu.log | jq -c 'select(.log.level == "WARN" or .log.level == "ERROR") | {taso: .log.level, logger: .log.logger, viesti: .message[0:100]}'
  ```

  Tuloksessa on kolme käynnistyksen varoitusta ja yksi rivi loggerilta
  `com.github.kagkarlsson.scheduler.Scheduler`. Ehto on sama kuin `WarningsAlarm`illa ja
  `ErrorsAlarm`illa. Rivejä on neljä, eli `WarningsAlarm` ei vielä laukeaisi.

- **Trace:** avaa Jaeger osoitteessa `http://localhost:16686`, valitse palvelu `kitu` ja
  operaatio "Hae kotoutumiskoulutuksen kielitaidon päättötestit". Tracessa on virheeksi merkitty
  span `koealusta.import.suoritukset` ja sen alla epäonnistunut HTTP-kutsu.

### Vika korjaantuu

Käynnistä vale-Koealusta kolmannessa ikkunassa repositorion juuressa:

```shell
mkdir -p /tmp/koealusta/webservice/rest
cp docs/perehdytys/esimerkit/koealusta-vastaus.json /tmp/koealusta/webservice/rest/server.php
python3 -m http.server 9999 -d /tmp/koealusta
```

Käynnistä ajo uudelleen.

- Ajohistoriassa on nyt onnistunut ajo epäonnistuneen jälkeen.
- "Eräajot virhetilassa" palaa nollaan minuutin kuluessa.
- Etusivun kotoutumiskoulutuksen kortissa on yksi suoritus ja rivillä "Tuonnin virheet" 2.
- Lokiin ei tullut uusia varoituksia: aja `jq`-komento uudelleen.

Kaksi tuonnin virhettä ovat datavirheitä (väärä kutsumanimi ja puuttuva henkilötunnus). Ne eivät
hälytä, vaan niiden korjaaminen kuuluu oppilaitokselle. Tarkemmin sivulla
[Kotoutumiskoulutuksen päättötesti](./koto-paattotesti.md).

## 9. Lisälukemista

- [Ylläpito ja havainnointi](../technical/yllapito.md): lokit, hälytykset, varmuuskopiot ja
  varmuuskopion palautustesti
- [Infra ja CI/CD](./infra-ja-cicd.md): putki, stackit ja orpojen stackien poisto
- [Eräajot](../db-scheduler): jokaisen eräajon kuvaus
- `infra/README.md`, luku "Monitoring, alarms, investigations, Slack": hälytysten kulku
- `CLAUDE.md`, kohdat "Observability", "Scheduled work" ja "Deployments"

| Aihe                              | Tiedosto                                   |
| --------------------------------- | ------------------------------------------ |
| Lokien metric filterit ja alarmit | `infra/lib/log-groups-stack.ts`            |
| SNS topicit, Slack ja AWS Health  | `infra/lib/alarms-stack.ts`                |
| Servicen alarmit ja salaisuudet   | `infra/lib/service-stack.ts`               |
| Tilit ja Slack-kanavat            | `infra/lib/accounts.ts`                    |
| Pääsyloki                         | `observability/AccessLoggingConfiguration` |
| Renovaten säännöt                 | `.github/renovate.json`                    |
