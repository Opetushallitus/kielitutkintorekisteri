# Operations: hälytykset, päivitykset ja jatkuva ylläpito

_Päivitetty viimeksi 15.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

| Agenda                               |
| ------------------------------------ |
| 1. Automatisoidut osat               |
| 2. Esivaatimukset                    |
| 3. Hälytys Slackissa                 |
| 4. Renovaten PR ei mergeydy          |
| 5. Tietokantakyselyt                 |
| 6. Konfiguraatiomuutokset            |
| 7. Access logs: onko polkua kutsuttu |
| 8. Lisälukemista                     |

## 1. Automatisoidut osat

[![Operations — mistä viat ja virheet näkee](../technical/kaaviot/operations-signaalit.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/operations-signaalit.svg)

| Mikä                            | Miten se hoituu                                                                                                                                                               |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Deploy                          | Mainiin mergetty PR viedään CI-putkessa untuvalle, QA:lle ja tuotantoon. Ks. [Infra ja CI/CD](./infra-ja-cicd.md).                                                            |
| Riippuvuuspäivitykset           | Renovate avaa PR:n kolme päivää julkaisun jälkeen. Minor-, patch- ja actionien digest-päivitykset se lisää mergeää itse.                                                      |
| Käyttöjärjestelmän paketit      | Joka kerta kun image buildataan, haetaan siihen uusimmat paketit.                                                                                                             |
| Lambda-runtimet                 | Käyttävät `aws-cdk-lib`-kirjaston versiota, jonka Renovate päivittää.                                                                                                         |
| Varmuuskopiot                   | AWS Backup ottaa tietokannasta tilannekuvan päivittäin, viikoittain ja kuukausittain ja säilyttää ne viisi vuotta. Aurora palauttaa mihin tahansa hetkeen vuorokauden ajalta. |
| Eräajon kaatuminen              | Eräajo ajetaan uudelleen aikataulunsa mukaan. Jos syy oli ohimenevä, seuraava ajo onnistuu.                                                                                   |
| Integraatioiden uudelleenyritys | Epäonnistunut lähetys KOSKI-järjestelmään, KIOSiin ja Solkiin yritetään uudelleen seuraavalla ajolla.                                                                         |
| Datavirheet                     | KOSKI-järjestelmän hylkäämät suoritukset ja tuonnin virheet näkyvät etusivulla OPH:n virkailijalle, joka korjaa tai selvittää ne. Näistä ei tule hälytystä.                   |
| Hälytyksen päättyminen          | Alarm palaa tilaan `OK`, kun metriikka palaa raja-arvon alle. Ei tarvitse erillistä kuittausta.                                                                               |
| Tietoturvatarkistukset          | CodeQL analysoi koodin PR:issä ja viikoittain, ECR skannaa jokaisen imagen ja AWS audit etsii viikoittain orvot stackit.                                                      |

Ihmistä tarvitaan, kun

- Slackiin tulee hälytys (osio 3)
- Renovaten PR jää auki (osio 4)
- dataa pitää tarkistaa tai korjata tietokannasta (osio 5)
- asetusta, feature flagia tai salaisuutta pitää muuttaa (osio 6)
- pitää selvittää, onko jotain endpointia kutsuttu (osio 7).

## 2. Esivaatimukset

### Mise

Tarvittavat komentorivityökalut (AWS CLI, GitHub CLI jne.), asennetaan
[misellä](https://mise.jdx.dev). Versiot ovat tiedostossa `.mise.toml`.

1. Asenna mise (`brew install mise`) ja ota se käyttöön komentotulkissa ohjeen
   `mise help activate` mukaan.
2. Aja repon juuressa `mise trust` ja `mise install`.
3. Kirjaudu GitHubiin komennolla `gh auth login`.

Mise asettaa repon hakemistossa ympäristömuuttujan `AWS_PROFILE=oph-ktr-dev`, joten
AWS-komento ilman profiilia kohdistuu untuvaan. Anna muissa ympäristöissä profiili aina
valitsimella `--profile`.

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

Käynnistä Claude Code repon juuressa, jolloin se lukee `CLAUDE.md`:n. Claude käyttää
AWS:ää samoilla CLI-profiileilla ja GitHubia `gh`-komennolla. Kerro Claudelle aina ympäristö ja
pyydä sitä näyttämään komento ennen kuin se kirjoittaa mitään ympäristöön. Sivun esimerkkikehotteet ovat englanniksi, mutta Claude ymmärtää myös suomea.

**Untuva ja QA:** Claude voi selvittää ongelman itse. Avaa sille AWS-yhteys:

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
4. Anna tulos Claudelle, joka jatkaa selvitystä.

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
| `SendAuditLogsToKoskiErrors` | auditlokia KOSKI-järjestelmään välittävä Lambda epäonnistuu | Lue Lambdan `*-KoskiAuditLogsIntegration-function*` loki |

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

1. Kirjaudu tilille, josta viesti on tullut. Sen näkee hälytyksen nimestä, esim `CloudWatch Alarm | Dev-LogGroups-WarningsAlarm28FE28D4-12ldEvrr2B`
   on tullut Untuvalta. Avaa **CloudWatch → Alarms** ja alarm. Kuvaajasta näkee, milloin
   raja ylittyi ja onko tilanne ohi.
2. Avaa **CloudWatch → Logs Insights**, valitse log group `KituService` ja aikaväliksi
   hälytystä ympäröivä aikaväli. Aja kysely A tai B alta.
3. Stack trace kertoo luokan. Jos virhe tuli pyynnöstä, rivin `traceId`llä löytää koko pyynnön
   CloudWatchin traces-näkymästä (X-Ray). Sama tunniste näkyy käyttäjälle virhesivulla
   "Jäljitystunnisteena".
4. Jos logger on `com.github.kagkarlsson.scheduler.Scheduler`, eräajo kaatui. Avaa ympäristön
   `/db-scheduler`-sivu ja lue ajohistoriasta virheviesti.
5. `HealthCheckAlarm`issa avaa **ECS → Clusters → service**: välilehdeltä Tasks näkee, onko task
   käynnissä, ja Events-välilehdeltä, miksi se pysähtyi.

```
# Kysely A: viimeisimmät virheet stack tracen kera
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

> `ErrorsAlarm` fired in Slack from QA today at 14:05. Use Logs Insights on the log group
> `KituService` with the profile `oph-ktr-test` to find the errors that triggered it, and tell me
> the likely cause in the code. Don't change anything.

Tuotannossa Claude antaa kyselyn, ja sinä ajat sen:

> `ErrorsAlarm` fired in Slack from production today at 14:05. Don't use AWS. Give me a Logs
> Insights query for the log group `KituService` that shows the errors that triggered the alarm.
> I'll paste the result here; then tell me the likely cause in the code.

### Mitä sitten

| Syy                                     | Toimi                                                                              |
| --------------------------------------- | ---------------------------------------------------------------------------------- |
| Ulkoinen järjestelmä ei vastannut       | Ei mitään, jos seuraava ajo onnistuu. Muuten ota yhteyttä järjestelmän ylläpitoon. |
| Bugi                                    | Korjaa PR:llä. CI-putki vie korjauksen tuotantoon.                                 |
| Kirjasto varoittaa aiheetta toistuvasti | Laske loggerin tasoa asetuksella `logging.level.<logger>=ERROR` (osio 6).          |
| Task jumissa tai muisti täynnä          | **ECS → service → Update service → Force new deployment** käynnistää uuden taskin. |

## 4. Renovaten PR ei mergeydy

Renovaten avoimet PR:t näkyvät GitHubissa, ja Renovaten "Dependency Dashboard" -issue listaa
kaikki odottavat päivitykset.

| Mitä PR:ssä näkyy                                                                            | Syy                                                      | Toimi                                                                                                                                                                                                                |
| -------------------------------------------------------------------------------------------- | -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Kaikki tarkistukset vihreänä, mutta PR ei ole mergetty automaattisesti                       | Iso päivitys (major), joita ei yhdistetä automaattisesti | Lue julkaisutiedot, tee mahdollisesti tarvittavat koodimuutokset samaan haaraan ja valitse **Merge when ready**.                                                                                                     |
| Yksi tai useampi epäonnistunut testi                                                         | Päivitys rikkoo jotain                                   | Lue tarkistuksen loki, korjaa samaan haaraan tai sulje PR, jos päivitystä ei voi vielä ottaa.                                                                                                                        |
| `Infra lockfile in sync` ja `renovate/artifacts` punaisia, vain `infra/package.json` muuttui | Renovate ei osaa päivittää lockia `aws-cdk-lib`ille      | Päivitä lock haarassa: `gh pr checkout <numero>`, `cd infra && npm install`, commit ja push.                                                                                                                         |
| Kotlin-päivityksessä `Analyze (java-kotlin)` on punainen: `Kotlin version … is too recent`   | CodeQL ei vielä tue uutta Kotlin-versiota                | Odota. Kotlin-päivitys jää yleensä viikoiksi odottamaan, että CodeQL tukee versiota. Kun Renovate on vienyt mainiin uuden `github/codeql-action`in, valitse PR:n rebase-checkbox, jotta tarkistus ajetaan uudelleen. |
| PR poistui merge queuesta                                                                    | Jonon ajo epäonnistui                                    | Katso jonon ajon loki. Jos vika oli satunnainen, lisää PR uudelleen jonoon (**Merge when ready**).                                                                                                                   |
| Ristiriita mainin kanssa                                                                     | Toinen päivitys muutti samaa tiedostoa                   | Ei mitään: Renovate päivittää haaran itse. Jos haaraan on tehty käsin committeja, valitse PR:n rebase-checkbox.                                                                                                      |

Kun haaraan tehdään käsin commit, Renovate ei enää päivitä sitä itse.

### GitHub

1. Avaa PR ja sen **Checks**-välilehti. Punaisen tarkistuksen loki kertoo syyn.
2. Korjaa haarassa paikallisesti (`gh pr checkout <numero>`) ja aja `./mvnw test` tai
   `./scripts/check-formatting.sh` sen mukaan, mikä kaatui.
3. Pushaa haaraan ja valitse **Merge when ready**.

### Claude Code

> Renovate's PR #1234 doesn't merge. Use `gh` to find out which check fails and why. Fix it on
> the PR's branch and run the same checks locally, but don't push before I've reviewed the
> change.

> Go through Renovate's open PRs and tell me why each one is still open.

## 5. Tietokantakyselyt

Tietokanta on Aurora PostgreSQL, ja sen nimi on joka ympäristössä `kios`. Kehittäjän koneelta ei
ole verkkoyhteyttä tietokantaan, mutta kyselyjä voi tehdä RDS Data API:n kautta. Webakonsolissa
kyselyitä voi tehdä Query editorilla ja komentorivillä `aws rds-data`-komennolla. Taulut on kuvattu
[tietokantadokumentaatiossa](../db/).

Lukemiseen on joka ympäristössä käsin luotu tunnus `readonly_user`.
Muutoksiin tarvittavat pääkäyttäjän tunnukset ovat Secrets Managerissa salaisuudessa,
jonka nimessä on `DbStackSecret`.

### AWS-konsolissa

1. Kirjaudu ympäristön tilille ja avaa **RDS → Query editor**.
2. Valitse klusteri ja tunnus:
   - Lukemiseen valitse **Database username** -valikosta `readonly_user`.
   - Muutoksiin tarvitset pääkäyttäjän tunnukset. Avaa toisessa välilehdessä **Secrets Manager**,
     avaa salaisuus, jonka nimi alkaa `DbStackSecret` ja
     kopioi sen **Secret ARN**. Valitse Query editorin **Database username** -valikosta
     **Connect with a Secrets Manager ARN** ja liitä ARN kenttään **Secrets manager ARN**.
3. Kirjoita tietokannan nimeksi `kios` ja kirjaudu sisälle.
4. Kirjoita kysely ja valitse **Run**.

Query editor tallentaa muutoksen heti, eikä sitä voi perua. Jos sama korjaus tarvitaan kaikissa
ympäristöissä tai se koskee monta riviä, tee se mieluummin Flyway-migraationa PR:n kautta.

### Claude Code

Query editor hakee valikon tunnukset Secrets Managerista, joten untuvassa ja QA:ssa Claude voi
käyttää samaa `readonly_user`-tunnusta Data API:n kautta.

> Count how many YKI suoritukset have reached the state `ARVIOITU` this week in the QA database.
> Use the RDS Data API with the profile `oph-ktr-test` and the secret of the user
> `readonly_user`. `SELECT` only.

Tuotannossa pyydä Claudelta pelkkä SQL ja aja se itse Query editorissa:

> Write an SQL query that counts how many YKI suoritukset have reached the state `ARVIOITU` this
> week in the production database. Don't use AWS. The query may return counts only.

### Muista versiot

YKI- ja VKT-suorituksista tallennetaan jokainen saapunut versio omaksi rivikseen. Hae
viimeisin versio, muuten sama suoritus lasketaan monta kertaa:

```sql
SELECT DISTINCT ON (solki_id) solki_id, tutkintokieli, tutkintotaso, arviointitila, last_modified
FROM yki_suoritus
ORDER BY solki_id, last_modified DESC, id DESC;
```

## 6. Konfiguraatiomuutokset

| Mitä muutetaan                                                | Missä                                                                                                    | Miten tulee voimaan                                      |
| ------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| Sovelluksen asetus, feature flag tai eräajon aikataulu        | `server/src/main/resources/application.properties` (kaikki) ja `application-{untuva,qa,prod}.properties` | PR → main → putki deployaa ympäristöt järjestyksessä     |
| Salaisuus (tunnus, salasana, token)                           | Secrets Manager, ympäristön tilillä                                                                      | Uusi task: **Force new deployment**                      |
| Infra: Slack-kanava, alarmin raja, sähköpostin vastaanottajat | `infra/lib/accounts.ts` ja `infra/lib/*-stack.ts`                                                        | PR, jossa on jokaisen ympäristön CDK-diff → main → putki |
| Käyttöliittymän teksti tai ohjelinkki                         | Tolgee                                                                                                   | Etusivu → Ylläpito → **Tyhjennä käännösvälimuisti**      |

Ympäristön oma tiedosto ylimäärittelee yhteisen konfiguraation. Feature flagit ovat tavallisia asetuksia, esimerkiksi
`kitu.yki.arvioijarekisteri.integraatio.enabled=true`. Eräajon aikataulu on muotoa
`DAILY|04:00`, `FIXED_DELAY|900s` tai cron-muotoinen `0 0 7 ? * MON`.

### Asetus tai feature flag

1. Muuta ympäristön tiedostoa, esimerkiksi `application-qa.properties`.
2. Avaa PR ja mergeä se. Putki vie saman version untuvalle, QA:lle ja tuotantoon.
3. Tarkista ympäristössä, että muutos näkyy.

> Enable `kitu.yki.arvioijarekisteri.integraatio.enabled` in QA. Change
> `application-qa.properties`, explain what the flag controls and open a PR.

### Salaisuus AWS-konsolissa

1. Avaa ympäristön tilillä **Secrets Manager** ja salaisuus (`kielitesti-token`,
   `palvelukayttaja-password`, `palvelukayttaja-oauth-password`, `yki-api-user` tai
   `yki-api-password`).
2. **Retrieve secret value → Edit**, vaihda arvo ja tallenna.
3. Avaa **ECS → Clusters → service → Update service**, valitse **Force new deployment** ja
   päivitä. Task lukee salaisuudet käynnistyessään.

Älä muuta ECS-taskin ympäristömuuttujia tai muita CDK:n luomia resursseja konsolissa,
koska seuraava deploy palauttaa ne takaisin CDK-koodissa asetetuiksi.

## 7. Access logs: onko polkua kutsuttu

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
näkee auditlokista (log group `KituServiceAudit`). Pyyntö, joka hylättiin Opintopolun nginxin tasolla, ei
näy lokissa luonnollisesti lainkaan.

### AWS-konsolissa

1. Avaa ympäristön tilillä **CloudWatch → Logs Insights** ja valitse log group `KituService`.
2. Valitse aikaväli. Kysely laskutetaan luetun datan mukaan, joten älä hae tietoja kohtuuttoman pitkiltä ajoilta.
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

> Has the path `/kielitutkinnot/api/vkt/kios` been called in QA during the last 30 days? Use Logs
> Insights on the log group `KituService` with the profile `oph-ktr-test` and give me the counts
> per day, method and status code.

Tuotannossa:

> I want to know whether the path `/kielitutkinnot/api/vkt/kios` has been called in production
> during the last 30 days. Don't use AWS. Give me a Logs Insights query that counts the calls per
> day, method and status code. I'll paste the result here.

## 8. Lisälukemista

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
