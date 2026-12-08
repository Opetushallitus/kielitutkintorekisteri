# Operations: hälytykset, päivitykset ja jatkuva ylläpito

_Päivitetty viimeksi 8.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

| Agenda                 |
| ---------------------- |
| 1. Vastuualueet        |
| 2. Sanasto             |
| 3. Signaalin elinkaari |
| 4. Tekninen yleiskuva  |
| 5. Ansat ja päätökset  |
| 6. Ylläpito            |
| 7. Kokeile itse        |
| Kysymykset             |
| 8. Lisälukemista       |

## 1. Vastuualueet

Jatkuva ylläpito on neljä asiaa: hälytyksiin reagointi, integraatioiden virheiden seuranta,
riippuvuuspäivitykset ja varmuuskopiot. Suurin osa niistä hoituu itsestään, ja kehittäjän työ on
reagoida siihen, mikä ei hoitunut.

| Osapuoli       | Rooli                                                                                                |
| -------------- | ---------------------------------------------------------------------------------------------------- |
| Kehittäjä      | Seuraa Slack-kanavia, selvittää hälytykset, hyväksyy isot päivitykset ja korjaa epäonnistuneet ajot. |
| OPH-virkailija | Näkee etusivulta integraatioiden virheet ja korjaa ne, jotka johtuvat datasta.                       |
| CloudWatch     | Kerää lokit, tracet ja mittarit ja laukaisee hälytykset.                                             |
| AWS Chatbot    | Välittää hälytykset ja AWS:n ilmoitukset Slackiin.                                                   |
| Renovate       | Avaa riippuvuuspäivitysten PR:t ja vie pienet päivitykset tuotantoon itse.                           |
| GitHub Actions | Ilmoittaa epäonnistuneesta putkesta, ajaa CodeQL-analyysin ja viikoittaisen AWS-tarkistuksen.        |
| AWS Backup     | Ottaa tietokannasta varmuuskopiot.                                                                   |

[![Operations — mistä viat ja virheet näkee](../technical/kaaviot/operations-signaalit.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/operations-signaalit.svg)

Kolme asiaa, jotka kannattaa panna merkille:

- **Virheitä on kahta lajia.** Tekninen vika (sovellus ei vastaa, eräajo kaatuu, poikkeus lokissa)
  tulee hälytyksenä Slackiin. Datasta johtuva virhe (KOSKI-järjestelmä hylkää suorituksen,
  henkilöä ei löydy) ei hälytä, vaan näkyy sovelluksen etusivulla ja virhenäkymissä.
- **Slack:** Hälytykset, AWS:n ennakkoilmoitukset, haavoittuvuudet ja
  epäonnistuneet putket tulevat samoille kanaville. Konsoliin mennään vasta selvittämään.
- **Päivitykset menevät tuotantoon ilman ihmistä.** Renovate yhdistää pienet päivitykset itse.
  Ihmistä tarvitaan isoihin versiopäivityksiin ja PR:iin, joiden tarkistukset eivät mene läpi.

## 2. Sanasto

| Termi                | Merkitys                                                                                | Koodissa                                            |
| -------------------- | --------------------------------------------------------------------------------------- | --------------------------------------------------- |
| Alarm                | CloudWatchin hälytys: mittari ja raja, jonka ylitys lähettää ilmoituksen.               | `createAlarm` tiedostoissa `infra/lib/*-stack.ts`   |
| Metric filter        | Sääntö, joka laskee log groupin rivejä mittariksi.                                      | `LogErrors`, `LogWarnings` (`log-groups-stack.ts`)  |
| SNS topic            | Kanava, johon alarm julkaisee. Chatbot tilaa sen ja kirjoittaa Slackiin.                | `alarmSnsTopic`, `infoSnsTopic` (`alarms-stack.ts`) |
| Log group            | CloudWatch Logsin säiliö yhden lähteen lokeille.                                        | `KituService`, `KituServiceAudit`                   |
| Logs Insights        | CloudWatchin kyselytyökalu lokeille.                                                    | —                                                   |
| Trace ja span        | Yhden pyynnön tai eräajon kulku vaiheineen. Span on yksi vaihe.                         | `@WithSpan`, paketti `observability/`               |
| Application Signals  | CloudWatchin näkymä, joka laskee pyyntöjen määrät, viiveet ja virheet traceista.        | —                                                   |
| Auditloki            | Loki siitä, kuka katsoi tai muutti henkilötietoja. Välitetään myös KOSKI-järjestelmään. | paketti `auditlogs/`, log group `KituServiceAudit`  |
| Eräajo               | Ajastettu tehtävä. Ajetaan sovelluksen sisällä.                                         | `*ScheduledTasks`, db-scheduler                     |
| Integraation virhe   | Virhe, jonka toinen järjestelmä palautti yhdestä tietueesta. Tallennetaan tietokantaan. | esim. `KoskiErrorService`, `KielitestiErrorService` |
| Automerge            | Renovate lisää PR:n merge queueen itse, kun tarkistukset ovat vihreät.                  | `.github/renovate.json`                             |
| AWS Health -ilmoitus | AWS:n ennakkoilmoitus tulevasta muutoksesta, esimerkiksi runtimen tuen päättymisestä.   | `AwsHealthScheduledChanges` (`alarms-stack.ts`)     |
| Recovery point       | AWS Backupin yksi varmuuskopio.                                                         | `backups-stack.ts`                                  |

## 3. Signaalin elinkaari

### Hälytys

1. Mittari ylittää rajan viiden minuutin jaksolla, ja alarm siirtyy tilaan `ALARM`.
2. Alarm julkaisee SNS topiciin, ja Chatbot kirjoittaa viestin ympäristön Slack-kanavalle.
3. Kehittäjä selvittää syyn lokeista ja traceista.
4. Kun mittari palaa rajan alle, alarm palaa tilaan `OK`. Tilaa ei kuitata käsin.

| Alarm                        | Laukeaa, kun                                                | Tavallinen syy                                               |
| ---------------------------- | ----------------------------------------------------------- | ------------------------------------------------------------ |
| `ErrorsAlarm`                | lokissa on vähintään 3 `ERROR`-riviä 5 minuutissa           | Odottamaton poikkeus näkymässä tai rajapinnassa              |
| `WarningsAlarm`              | lokissa on vähintään 5 `WARN`-riviä 5 minuutissa            | Eräajo kaatuu toistuvasti tai ulkoinen järjestelmä ei vastaa |
| `LoadBalancer5xxAlarm`       | sovellus vastaa vähintään 4 kertaa 5xx-tilalla 5 minuutissa | Sama kuin edellä, tai task ei vastaa                         |
| `CpuUtilization`             | servicen CPU-käyttö on vähintään 50 %                       | Raskas eräajo tai kysely                                     |
| `MemoryUtilization`          | servicen muistinkäyttö on vähintään 90 %                    | Ei tavallista syytä: raja on JVM:n keon katon yläpuolella    |
| `HealthCheckAlarm`           | julkinen osoite ei vastaa Route53 health checkiin           | Sovellus on alhaalla tai deploy on kesken                    |
| `SendAuditLogsToKoskiErrors` | auditlokia välittävä Lambda epäonnistuu                     | KOSKI-järjestelmän jono tai rooli ei ole käytettävissä       |

### Muut ilmoitukset

| Ilmoitus                                              | Mistä tulee                                                                               | Mitä tehdään                                                                     |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| "YKI-suorituksia saapuu" ja yhteenveto                | Solki lähettää erän arvioituja suorituksia tuotantoon; yksittäiset tulevat päiväkoosteena | Ei mitään. Tieto menee myös sähköpostilla OPH:lle.                               |
| "YKI-arvioija on passivoitu oppijanumerorekisterissä" | Viikoittainen eräajo löysi oppijanumerorekisteristä menehtyneen tai passivoidun arvioijan | Ei mitään. OPH:n virkailija saa saman sähköpostilla ja passivoi arviointikaudet. |
| AWS Health                                            | AWS ilmoittaa tulevasta muutoksesta                                                       | Lue ilmoitus ja tee muutos ennen määräpäivää.                                    |
| ECR-skannaus                                          | Uudessa imagessa on `CRITICAL`- tai `HIGH`-haavoittuvuus                                  | Päivitä riippuvuus tai pohjaimage.                                               |
| AWS Backup                                            | Varmuuskopio tai palautus valmistui tai epäonnistui                                       | Onnistunut: ei mitään. Epäonnistunut: selvitä AWS Backup -konsolista.            |
| Build tai AWS audit epäonnistui                       | GitHub Actions, mainin ajo                                                                | Avaa ajo linkistä. Ks. [Infra ja CI/CD](./infra-ja-cicd.md).                     |

### Eräajon virhe

| Tilanne                        | Mitä tapahtuu                                                                                   |
| ------------------------------ | ----------------------------------------------------------------------------------------------- |
| Eräajo heittää poikkeuksen     | Ajo kirjataan epäonnistuneeksi ajohistoriaan, ja lokiin tulee `WARN`-rivi pinojälkineen.        |
| Etusivu                        | Rivin "Eräajot virhetilassa" luku kasvaa.                                                       |
| Seuraava ajo                   | Eräajo ajetaan uudelleen aikataulunsa mukaan. Kun ajo onnistuu, luku palaa nollaan.             |
| Yksittäinen tietue epäonnistuu | Useimmat ajot jatkavat muihin tietueisiin ja kirjaavat virheen tietokantaan. Ajo itse onnistuu. |

### Riippuvuuspäivitys

| Tilanne                                        | Mitä tapahtuu                                                                   |
| ---------------------------------------------- | ------------------------------------------------------------------------------- |
| Riippuvuudesta julkaistaan uusi versio         | Renovate avaa PR:n, kun julkaisusta on kulunut kolme päivää.                    |
| Pieni päivitys (minor, patch, actionin digest) | Renovate lisää PR:n merge queueen, ja päivitys kulkee putken läpi tuotantoon.   |
| Iso päivitys (major)                           | PR jää auki. Kehittäjä lukee muutokset, korjaa koodin tarvittaessa ja yhdistää. |
| Tarkistus epäonnistuu                          | PR jää auki, kunnes kehittäjä korjaa sen.                                       |
| PR on ristiriidassa mainin kanssa              | Renovate päivittää haaran itse.                                                 |

## 4. Tekninen yleiskuva

### Lokit, tracet ja mittarit

| Mitä                 | Missä                          | Sisältö                                                                                 |
| -------------------- | ------------------------------ | --------------------------------------------------------------------------------------- |
| Sovelluksen loki     | log group `KituService`        | JSON-rivejä (ECS-muoto): `@timestamp`, `log.level`, `log.logger`, `message`, `error.*`  |
| Auditloki            | log group `KituServiceAudit`   | Henkilötietojen katselut ja muutokset sekä kirjautumiset                                |
| Tracet               | log group `aws/spans`, X-Ray   | Jokainen pyyntö ja eräajo spaneineen                                                    |
| Pyyntöjen mittarit   | CloudWatch Application Signals | Määrät, viiveet ja virheet poluittain, laskettu traceista                               |
| Sovelluksen mittarit | CloudWatch, namespace `kitu`   | Vain muutama valittu: muisti, tietokantayhteydet ja eräajojen valmistumiset             |
| Alarmien mittarit    | CloudWatch, namespace `Kitu`   | `LogErrors`, `LogWarnings`, `PostYkiSuoritusYleisetKielet`, `PostYkiSuoritusMuutKielet` |

Sovellus kirjoittaa lokin stdoutiin, ja ECS vie sen log groupiin. Tracet ja mittarit vie taskin
toinen kontti, OpenTelemetry-kerääjä. Virhesivulla näkyy pyynnön trace id, jolla pyynnön löytää
traceista.

### Slack-kanavat

| Kanava                                   | Sisältö                                                           |
| ---------------------------------------- | ----------------------------------------------------------------- |
| `kielitutkintorekisteri-alerts`          | Tuotannon ja Util-tilin hälytykset ja ilmoitukset                 |
| `kielitutkintorekisteri-alerts-dev-test` | Untuvan ja QA:n hälytykset ja ilmoitukset                         |
| `kielitutkintorekisteri`                 | Tuotannon YKI-suoritusilmoitukset ja arvioijarekisterin herätteet |

### Etusivu ja virhenäkymät

Etusivun kortit näyttävät integraatioiden virheiden määrät, ja jokainen rivi on linkki näkymään.
Luvut ovat välimuistissa minuutin.

| Etusivun rivi                        | Mitä se kertoo                                   |
| ------------------------------------ | ------------------------------------------------ |
| Koski-siirron virheet (YKI ja VKT)   | KOSKI-järjestelmä hylkäsi suorituksen            |
| Arvioijien Solki-lähetyksen virheet  | Arvioijan lähetys Solkiin epäonnistui            |
| Virheelliset arvioijahakemukset      | Atarun hakemusta ei voitu ottaa tarkistettavaksi |
| Tuonnin virheet (kotoutumiskoulutus) | Koealustan suoritusta ei voitu tallentaa         |
| Eräajot virhetilassa                 | Eräajon viimeisin ajo epäonnistui                |

Eräajojen tilan, ajohistorian ja käsin käynnistyksen näkee osoitteesta `/db-scheduler`. Ajot on
kuvattu sivulla [Eräajot](../db-scheduler).

### Päivitykset ja tietoturvatarkistukset

| Mekanismi                  | Mitä tekee                                                                          | Määritelty                        |
| -------------------------- | ----------------------------------------------------------------------------------- | --------------------------------- |
| Renovate                   | Päivittää Maven-, npm-, Docker- ja mise-riippuvuudet sekä GitHub Actionsin actionit | `.github/renovate.json`           |
| Käyttöjärjestelmän paketit | Päivitykset haetaan imagea rakennettaessa                                           | `Dockerfile`                      |
| Lambda-runtimet            | Seuraavat `aws-cdk-lib`-kirjaston versiota                                          | `Runtime.NODEJS_LATEST`           |
| CodeQL                     | Analysoi Kotlin- ja TypeScript-koodin PR:ssä, mainissa ja viikoittain               | `.github/workflows/codeql.yml`    |
| ECR-skannaus               | Skannaa jokaisen ECR:ään viedyn imagen                                              | `container-repository-stack.ts`   |
| `npm audit signatures`     | Tarkistaa npm-pakettien allekirjoitukset ennen deployta ja selaintestejä            | `build.yml`                       |
| AWS audit                  | Etsii viikoittain orvot stackit ja vanhentuneet Lambda-runtimet                     | `.github/workflows/aws-audit.yml` |

### Varmuuskopiot

| Varmuuskopio                       | Mitä                                                             | Säilytys     |
| ---------------------------------- | ---------------------------------------------------------------- | ------------ |
| AWS Backup                         | Tietokannan tilannekuva päivittäin, viikoittain ja kuukausittain | viisi vuotta |
| Auroran automaattinen varmuuskopio | Palautus mihin tahansa hetkeen                                   | vuorokausi   |
| S3-bucketin versiointi             | Tehtäväpankin poistetun tai korvatun tiedoston aiempi versio     | 30 päivää    |

## 5. Ansat ja päätökset

Jokaisesta kohdasta kerrotaan, mitä ei saa rikkoa ja miksi, sekä tarvittaessa, miten toimitaan.

### `WARN` ja `ERROR` ovat hälytyksiä

- **Sääntö:** kirjaa `WARN` tai `ERROR` vain, kun kehittäjän pitää reagoida. Tavallinen tapahtuma
  on `INFO`.
- **Miksi:** alarmit laskevat rivejä tasosta, eivät sisällöstä. Viisi varoitusta viidessä
  minuutissa hälyttää, ja toistuva turha hälytys opettaa ohittamaan kanavan.
- **Miten:** jos kirjasto tuottaa toistuvan aiheettoman varoituksen, laske sen loggerin tasoa
  asetuksella `logging.level.<logger>` tiedostossa `application.properties`.

### Mittarit ovat sallittujen lista

- **Sääntö:** sovellus vie CloudWatchiin vain erikseen sallitut mittarit. Älä poista asetusta
  `management.metrics.enable.all=false`.
- **Miksi:** CloudWatch laskuttaa jokaisesta mittarin ja tunnisteyhdistelmän sarjasta. Kaikkien
  mittarien vienti oli ympäristöjen suurin yksittäinen kustannus.
- **Miten:** uusi mittari sallitaan rivillä `management.metrics.enable.<nimi>=true`. Tarkista
  ensin, montako tunnisteyhdistelmää sillä on. Pyyntöjen viiveet ja virheet saa Application
  Signalsista ilman omaa mittaria.

### Metric filter näkee yhden rivin kerrallaan

- **Sääntö:** kun muutat metric filteriä, testaa lauseke oikeilla riveillä ennen deployta.
- **Miksi:** virheellinen lauseke ei tuota virhettä, vaan mittari jää tyhjäksi ja alarm
  pysyy tilassa `OK`. Lauseke ei voi viitata JSON-avaimeen, jossa on piste, eikä yhdistää kahden
  rivin kenttiä.
- **Miten:** hae Logs Insightsilla muutama rivi tiedostoon ja aja
  `aws logs test-metric-filter --filter-pattern '<lauseke>' --log-event-messages file://rivit.json`.

### Lokiin ei kirjoiteta henkilötietoja eikä salaisuuksia

- **Sääntö:** älä kirjaa lokiin tai spaniin henkilötunnuksia, nimiä, pyyntöjen runkoja tai
  ulkoisten järjestelmien osoitteita kyselyparametreineen.
- **Miksi:** lokit ja tracet säilyvät AWS:ssä pitkään ja näkyvät kaikille, joilla on pääsy
  tilille. Koealustan tunniste kulkee osoitteen kyselyparametrina.
- **Miten:** kirjaa tunniste (oppijanumero, suorituksen id), ei sisältöä. Pääsyloki kirjaa
  kyselyparametreista vain nimet, ja `SalaisuudetPiilottavaSpanExporter` peittää tunnisteet
  spaneista.

### Käsin käynnistettävä eräajo tarvitsee aikataulun

- **Sääntö:** anna vain käsin ajettavalle eräajolle aikataulu `0 0 0 29 2 ?`, älä arvoa `-`.
- **Miksi:** pois kytketty eräajo ei näy eräajojen hallinnassa, joten sitä ei voi käynnistää.

### Eräajojen hallinta on auki kaikille virkailijoille

- **Sääntö:** älä rajaa eräajojen hallinnan käynnistys- ja poistotoimintoja.
- **Miksi:** käsin ajettavat eräajot nojaavat siihen, että virkailija voi käynnistää ne.
  Ratkaisu on katselmoitu ja hyväksytty.

### Automaattiset tutkimukset ovat pois päältä

- **Sääntö:** `automaticInvestigations` on `false` kaikissa ympäristöissä.
- **Miksi:** jokainen hälytyksestä käynnistyvä Amazon Q -tutkimus ajaa laskutettavia kyselyitä,
  ja kustannus oli hyötyyn nähden suuri.
- **Miten:** tutkimuksen voi käynnistää käsin CloudWatch-konsolista alarmin sivulta.

## 6. Ylläpito

### Mistä näkee, mitä tapahtuu

| Mitä haluat tietää                          | Mistä                                                       |
| ------------------------------------------- | ----------------------------------------------------------- |
| Onko jokin hälyttänyt                       | Slack-kanavat. Alarmien nykytila: CloudWatch → Alarms.      |
| Mitä lokissa on                             | CloudWatch → Logs Insights, log group `KituService`         |
| Mitä yhdessä pyynnössä tapahtui             | CloudWatch → X-Ray traces: hae virhesivun trace id:llä      |
| Mikä polku on hidas tai virheilee           | CloudWatch → Application Signals → Services → `kitu`        |
| Onko eräajo mennyt läpi                     | `/db-scheduler`: tila ja ajohistoria virheviesteineen       |
| Onko integraatioissa virheitä               | Etusivu                                                     |
| Kuka katsoi henkilön tietoja                | Logs Insights, log group `KituServiceAudit`                 |
| Mitä päivityksiä odottaa                    | GitHub: Renovaten avoimet PR:t                              |
| Onko koodissa tai imagessa haavoittuvuuksia | GitHub → Security → Code scanning, ECR-konsoli Util-tilillä |

Logs Insights -kyselyjä:

```
# Viimeisimmät virheet ja varoitukset
fields @timestamp, log.level, log.logger, message
| filter log.level in ["ERROR", "WARN"]
| sort @timestamp desc
| limit 50

# Yhden virheen pinojälki
fields @timestamp, message, error.type, error.stack_trace
| filter log.level = "ERROR"
| sort @timestamp desc
| limit 5

# Mikä logger tuottaa varoitukset
filter log.level = "WARN"
| stats count() by log.logger
| sort count() desc
```

### Tavalliset tilanteet

- **`ErrorsAlarm` tai `LoadBalancer5xxAlarm` hälyttää.** Aja ensimmäinen kysely hälytyksen
  ajalta. Pinojälki kertoo luokan. Jos virhe tuli käyttäjän pyynnöstä, katso sen trace.
- **`WarningsAlarm` hälyttää.** Aja kolmas kysely. Jos logger on `…scheduler.Scheduler`, eräajo
  kaatuu: avaa `/db-scheduler` ja lue virheviesti. Useimmiten ulkoinen järjestelmä ei vastaa, ja
  ajo onnistuu seuraavalla kerralla.
- **`HealthCheckAlarm` hälyttää.** Katso ECS-konsolista, onko servicellä käynnissä oleva task ja
  mitä servicen eventit kertovat. Katso myös, onko deploy kesken.
- **"Eräajot virhetilassa" ei ole nolla.** Avaa `/db-scheduler`, lue virheviesti ja käynnistä ajo
  uudelleen, kun syy on korjattu.
- **Virkailija kysyy, miksi suoritus ei näy Oma Opintopolussa.** Katso etusivulta Koski-siirron
  virheet. Virhenäkymä näyttää KOSKI-järjestelmän vastauksen.
- **Renovaten PR on punainen.** Lue epäonnistunut tarkistus. Korjaa koodi samaan haaraan tai
  sulje PR, jos päivitystä ei voi vielä ottaa.
- **AWS Health ilmoittaa vanhenevasta Lambda-runtimesta.** Syy on yleensä orpo stack. Aja `AWS
audit` ja poista stack ohjeen [Infra ja CI/CD](./infra-ja-cicd.md) mukaan.

### Käsin tehtävät toimet

| Toimi                             | Miten                                                                                                     |
| --------------------------------- | --------------------------------------------------------------------------------------------------------- |
| Eräajon käynnistys                | `/db-scheduler`: valitse ajo ja Run now                                                                   |
| Käännösten päivitys heti          | Etusivu → Ylläpito → Tyhjennä käännösvälimuisti                                                           |
| Sovelluksen uudelleenkäynnistys   | ECS-konsoli: service → Update service → Force new deployment                                              |
| Salaisuuden vaihto                | Päivitä arvo Secrets Managerissa ja käynnistä sovellus uudelleen. Task lukee salaisuudet käynnistyessään. |
| Varmuuskopion palautustesti       | Ohje sivulla [Ylläpito ja havainnointi](../technical/yllapito.md)                                         |
| SQL-kysely tuotannon tietokantaan | RDS Data API: `aws rds-data execute-statement`. Tietokantaan ei ole verkkoyhteyttä kehittäjän koneelta.   |

## 7. Kokeile itse

Harjoitus ajetaan paikallisesti ilman AWS-tunnuksia. Siinä eräajo kaatuu, koska ulkoinen
järjestelmä ei vastaa, ja sama virhe etsitään neljästä paikasta: eräajojen hallinnasta,
etusivulta, lokista ja traceista. Lopuksi vika korjataan.

### Käynnistys

Sovellus käynnistetään ilman `humanlog`ia, jotta loki näkyy samassa JSON-muodossa kuin
CloudWatchissa:

```shell
docker compose up -d db jaeger

cd server
KITU_KOTOUTUMISKOULUTUS_KOEALUSTA_BASEURL=http://localhost:9999 \
KITU_KOTOUTUMISKOULUTUS_KOEALUSTA_SCHEDULING_IMPORT_SCHEDULE='0 0 0 29 2 ?' \
  ../scripts/start_offline_dev.sh ./mvnw spring-boot:run | tee /tmp/kitu.log
```

Ensimmäinen asetus ohjaa Koealustan haun porttiin, jossa ei vielä ole mitään. Toinen antaa
eräajolle aikataulun, jotta sen voi käynnistää käsin.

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
  `com.github.kagkarlsson.scheduler.Scheduler`. Ehto on sama kuin `LogWarnings`- ja
  `LogErrors`-metric filtereillä. Rivejä on neljä, eli `WarningsAlarm` ei vielä laukeaisi.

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

## 8. Lisälukemista

Dokumentaatio:

- [Ylläpito ja havainnointi](../technical/yllapito.md): lokit, hälytykset, varmuuskopiot ja
  palautustesti
- `infra/README.md`, luku "Monitoring, alarms, investigations, Slack": hälytysten kulku ja roolit
  tarkasti
- [Eräajot](../db-scheduler): jokaisen eräajon kuvaus
- `CLAUDE.md`, kohdat "Observability" ja "Scheduled work"

Tiedostot, joista näkee toiminnan:

| Aihe                              | Tiedosto                                                   |
| --------------------------------- | ---------------------------------------------------------- |
| Lokien metric filterit ja alarmit | `infra/lib/log-groups-stack.ts`                            |
| SNS topicit, Slack ja AWS Health  | `infra/lib/alarms-stack.ts`                                |
| Servicen alarmit                  | `infra/lib/service-stack.ts`                               |
| Slack-kanavat ympäristöittäin     | `infra/lib/accounts.ts`                                    |
| Lokin muoto ja sallitut mittarit  | `server/src/main/resources/application.properties`         |
| Etusivun luvut                    | `etusivu/DashboardService`                                 |
| Renovaten säännöt                 | `.github/renovate.json`                                    |
| Lokirivin kokorajat               | `observability/LogLineSizeLimits`, `LogLineSizeLimitsTest` |
| Ajohistorian kirjaus              | `SuorituslokiTest`                                         |
