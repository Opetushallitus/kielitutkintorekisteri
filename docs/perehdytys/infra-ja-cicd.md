# Infra ja CI/CD

| Agenda                 |
| ---------------------- |
| 1. Vastuualueet        |
| 2. Sanasto             |
| 3. Muutoksen elinkaari |
| 4. Tekninen yleiskuva  |
| 5. Ansat ja päätökset  |
| 6. Ylläpito            |
| 7. Kokeile itse        |
| Kysymykset             |
| 8. Lisälukemista       |

## 1. Vastuualueet

Kielitutkintorekisteri ajetaan AWS:ssä kolmessa ympäristössä: Untuva (dev), QA/Pallero (test) ja
tuotanto. Jokainen ympäristö on omalla AWS-tilillään, ja kaikki kolme rakennetaan samasta koodista:
hakemiston `infra/` AWS CDK -appista. Neljäs tili, Util, säilyttää sovelluksen Docker-imaget.

Main-haaraan päätynyt muutos kulkee GitHub Actionsin putkessa (`.github/workflows/build.yml`) ilman
käsin tehtäviä vaiheita untuvalle, QA:lle ja tuotantoon. Sama putki vie sekä sovelluksen uuden
version että infrastruktuurin muutokset.

### Deployment-putki

| Osapuoli               | Rooli                                                                                                 |
| ---------------------- | ----------------------------------------------------------------------------------------------------- |
| Kehittäjä              | Avaa PR:n ja lisää sen merge queueen. Ei deployaa käsin.                                              |
| Renovate               | Avaa riippuvuuspäivitysten PR:t ja lisää pienet päivitykset jonoon itse.                              |
| GitHub Actions         | Ajaa testit ja tarkistukset, rakentaa imagen, deployaa ympäristöt ja julkaisee dokumentaatiosivuston. |
| Merge queue            | Testaa PR:n mainin kärkeä vasten ja siirtää mainin testattuun committiin.                             |
| Util-tili              | ECR repository `kitu`, josta jokainen ympäristö hakee imagen.                                         |
| Dev-, Test-, Prod-tili | Ympäristön resurssit: verkko, tietokanta, palvelu, lokit, hälytykset ja varmuuskopiot.                |
| AWS CDK                | Muuntaa `infra/`-hakemiston TypeScript-koodin CloudFormation-stackeiksi ja päivittää ne.              |

```
PR ──► merge queue ──► main
                         │
                         ├─► Build image ──► ECR (Util-tili), tagina commitin SHA
                         ├─► Util
                         │
                         └─► Dev ──► Test ──► Prod ──► dokumentaatiosivusto
                             (jokainen: cdk deploy "<Ympäristö>/**")
```

Kolme asiaa, jotka kannattaa panna merkille:

- **Jokainen mainin commit menee tuotantoon.** Ympäristöjen välissä ei ole hyväksyntää eikä
  odotusaikaa. Tuotantoon päätyvän koodin tarkistuspiste on PR ja merge queue.
- **Image rakennetaan kerran.** Sama commitin SHA:lla tagattu image viedään untuvalle, QA:lle ja
  tuotantoon. Ympäristöjen erot ovat Spring-profiilissa ja tiedostossa `infra/lib/accounts.ts`.
- **Infra ja sovellus kulkevat samassa putkessa.** `cdk deploy` päivittää ympäristön kaikki stackit.
  Sovelluksen uusi versio on yksi muutos muiden joukossa: Service-stackin imagen tagi vaihtuu.

## 2. Sanasto

| Termi                | Merkitys                                                                                                              | Koodissa                                                    |
| -------------------- | --------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| Stack                | CloudFormation-stack: joukko AWS-resursseja, jotka luodaan, päivitetään ja poistetaan yhdessä.                        | `infra/lib/*-stack.ts`                                      |
| Stage                | CDK:n ryhmä stackeja, jotka viedään yhdelle tilille. Niitä on neljä.                                                  | `Util`, `Dev`, `Test`, `Prod` (`infra/bin/infra.ts`)        |
| Ympäristö            | Kielitutkintorekisterin yksi asennus. Samalla ympäristöllä on eri nimi eri paikoissa, ks. taulukko alla.              | `deploymentAccounts` (`infra/lib/accounts.ts`)              |
| Util-tili            | Jaettu tili, jossa on vain ECR repository ja siihen liittyvät roolit ja ilmoitukset.                                  | `UtilityStage`                                              |
| Image                | Sovelluksen Docker-image. Tagi on commitin SHA, eikä tagia voi kirjoittaa uudelleen.                                  | `Dockerfile`, `ContainerRepositoryStack`                    |
| `TAG`                | Ympäristömuuttuja, joka kertoo CDK:lle, mikä image palveluun viedään.                                                 | `getEnv("TAG")`                                             |
| Synth                | CDK-koodin ajo, joka tuottaa CloudFormation-templatet hakemistoon `cdk.out`. Ei kosketa AWS:ään.                      | `npx cdk synth`                                             |
| Deploy ja diff       | Deploy päivittää stackit. Diff vertaa synthin tulosta tilillä oleviin stackeihin ja kirjoittaa erot PR:n kommentiksi. | `_deploy-env.yml`: työt `deploy` ja `diff`                  |
| Merge queue          | GitHubin jono, jonka kautta kaikki muutokset tulevat mainiin.                                                         | `on: merge_group`                                           |
| Pakollinen tarkistus | Työ, jonka on onnistuttava tai ohituttava ennen kuin PR pääsee mainiin.                                               | repositorion ruleset `Main`                                 |
| OIDC-rooli           | AWS-rooli, jonka GitHub Actions saa käyttöönsä ilman tallennettuja avaimia.                                           | `kitu-github-actions-role`, `kitu-github-actions-diff-role` |
| GitHub-ympäristö     | GitHubin asetus, joka antaa deploy-työlle tilin numeron ja rajaa, mistä haarasta deployn saa ajaa.                    | `environment:` työn määrittelyssä                           |
| Bootstrap            | CDK:n oma stack ja roolit, joiden on oltava tilillä ennen ensimmäistä deployta.                                       | stack `CDKToolkit`, roolit `cdk-hnb659fds-*`                |
| Orpo stack           | Stack, joka on poistettu koodista mutta on yhä tilillä. Mikään ei enää päivitä sitä.                                  | `infra/scripts/audit-deployed-stacks.sh`                    |

### Ympäristöjen nimet

| Stage ja stackien etuliite | Tili           | Spring-profiili | AWS-profiili   | Osoite                                                   |
| -------------------------- | -------------- | --------------- | -------------- | -------------------------------------------------------- |
| `Util`                     | `961341524988` | —               | `oph-ktr-util` | —                                                        |
| `Dev`                      | `682033502734` | `untuva`        | `oph-ktr-dev`  | `https://virkailija.untuvaopintopolku.fi/kielitutkinnot` |
| `Test`                     | `961341546901` | `qa`            | `oph-ktr-test` | `https://virkailija.testiopintopolku.fi/kielitutkinnot`  |
| `Prod`                     | `515966535475` | `prod`          | `oph-ktr-prod` | `https://virkailija.opintopolku.fi/kielitutkinnot`       |

Puheessa ympäristöt ovat untuva, QA ja tuotanto. Koodissa `Dev` ja `untuva` tarkoittavat samaa
ympäristöä, samoin `Test`, `qa` ja `Pallero`. Vaihtelevat nimet ovat perua eri tiimien käytännöistä.

## 3. Muutoksen elinkaari

### PR:stä tuotantoon

| Vaihe                         | Mitä tapahtuu                                                                                                                                                                 |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| PR avataan                    | Ajetaan muotoilun ja workflow-tiedostojen tarkistus sekä `infra/`-riippuvuuksien lukitustiedoston tarkistus. Palvelin- ja selaintestit ajetaan, jos PR koskee niiden polkuja. |
| PR koskee `infra/`-hakemistoa | Lisäksi ajetaan `cdk diff` tileille Util, Dev, Test ja Prod, ja jokaisesta tulee PR:ään oma kommentti.                                                                        |
| PR lisätään jonoon            | Jono yhdistää PR:n mainin kärkeen ja ajaa tarkistukset uudelleen. Image rakennetaan, mutta sitä ei viedä ECR:ään. Diffiä ja deployta ei ajeta.                                |
| Jono hyväksyy                 | Main siirtyy täsmälleen siihen committiin, jonka jono testasi.                                                                                                                |
| Mainin ajo alkaa              | Testejä ei ajeta uudelleen, koska jono on jo testannut saman commitin. Image rakennetaan ja viedään ECR:ään. Util-tilin stackit päivitetään.                                  |
| Dev                           | Alkaa, kun image on ECR:ssä. Päivittää untuvan stackit.                                                                                                                       |
| Test                          | Alkaa, kun Dev onnistui. Päivittää QA:n stackit.                                                                                                                              |
| Prod                          | Alkaa, kun Test onnistui. Päivittää tuotannon stackit.                                                                                                                        |
| Dokumentaatio                 | Alkaa, kun Prod onnistui. Rakentaa ja julkaisee GitHub Pages -sivuston: nämä sivut, tietokantakaaviot ja komponenttikaaviot.                                                  |

Testit ajetaan vain tarvittaessa: työ `List changes` katsoo, mitä polkuja muutos koskee.
Esimerkiksi pelkkä dokumentaatiomuutos ohittaa palvelin- ja selaintestit. Ohitettu työ kelpaa
pakolliseksi tarkistukseksi.

### Mitä yhden ympäristön deploy tekee

1. Työ kirjautuu ympäristön tilille OIDC-roolilla `kitu-github-actions-role`.
2. `npx cdk deploy --exclusively "<Ympäristö>/**"` ajaa synthin ja päivittää ympäristön
   stackit riippuvuusjärjestyksessä. Stack, jossa mikään ei muuttunut, ohitetaan.
3. Service-stackin imagen tagi on muuttunut, joten ECS käynnistää uuden taskin vanhan rinnalle.
4. Uusi task ajaa käynnistyessään tietokannan Flyway-migraatiot.
5. Load balancer kutsuu osoitetta `/kielitutkinnot/actuator/health`. Kun uusi task vastaa
   kahdesti peräkkäin, liikenne siirtyy sille ja vanha task pysäytetään.

Deploy-työn lokissa näkyy CloudFormationin etenemisen lisäksi sovelluksen oma loki, koska työ
seuraa log groupia `KituService` deployn ajan.

### Kun jokin epäonnistuu

| Tilanne                                  | Mitä tapahtuu                                                                                       |
| ---------------------------------------- | --------------------------------------------------------------------------------------------------- |
| Tarkistus epäonnistuu PR:ssä             | PR:ää ei voi lisätä jonoon.                                                                         |
| Tarkistus epäonnistuu jonossa            | PR poistetaan jonosta, eikä main muutu.                                                             |
| Uusi task ei käynnisty tai ei vastaa     | ECS:n circuit breaker palauttaa edellisen version, ja vanha task jatkaa. Deploy-työ epäonnistuu.    |
| Stackin päivitys epäonnistuu             | CloudFormation palauttaa stackin edelliseen tilaan. Deploy-työ epäonnistuu.                         |
| Deploy epäonnistuu yhdessä ympäristössä  | Seuraavia ympäristöjä ei päivitetä. Jos Dev epäonnistuu, QA ja tuotanto jäävät edelliseen versioon. |
| Mikä tahansa mainin ajon työ epäonnistuu | `slack-notifier.yml` lähettää Slackiin ilmoituksen, jossa on linkit epäonnistuneisiin töihin.       |

Epäonnistuneen työn voi käynnistää uudelleen GitHubin ajosivulta. Ketju jatkuu siitä, mihin se jäi.

## 4. Tekninen yleiskuva

### Tiedostot

| Tiedosto                               | Sisältö                                                                         |
| -------------------------------------- | ------------------------------------------------------------------------------- |
| `infra/bin/infra.ts`                   | CDK-appin juuri: luo staget `Util`, `Dev`, `Test` ja `Prod`                     |
| `infra/lib/accounts.ts`                | Ympäristöjen erot: tili, verkko, osoite, Slack-kanavat, KOSKI-järjestelmän tili |
| `infra/lib/environment-stage.ts`       | Yhden ympäristön stackit ja niiden väliset riippuvuudet                         |
| `infra/lib/utility-stage.ts`           | Util-tilin stackit                                                              |
| `infra/lib/*-stack.ts`                 | Stackit, yksi tiedostoa kohden                                                  |
| `infra/README.md`                      | Infran tarkka kuvaus. Päivitetään samassa commitissa kuin infra.                |
| `Dockerfile`                           | Sovelluksen image                                                               |
| `.github/workflows/build.yml`          | Putki: tarkistukset, image, deploy-ketju, dokumentaatio                         |
| `.github/workflows/_deploy-env.yml`    | Yhden ympäristön deploy tai diff. `build.yml` kutsuu tätä neljästi.             |
| `.github/workflows/aws-audit.yml`      | Viikoittainen tarkistus: orvot stackit ja vanhentuneet Lambda-runtimet          |
| `.github/workflows/codeql.yml`         | CodeQL-analyysi                                                                 |
| `.github/workflows/slack-notifier.yml` | Ilmoitus Slackiin, kun mainin `Build`- tai `AWS audit` -ajo epäonnistuu         |
| `.github/renovate.json`                | Renovaten asetukset                                                             |
| `.mise.toml`                           | Työkalujen versiot. Sama tiedosto ohjaa kehittäjän konetta ja CI:tä.            |

### Ympäristön stackit

Jokaisessa ympäristössä on samat 13 stackia. Stackin nimi tilillä on `<Stage>-<Stack>`, esimerkiksi
`Prod-Service`.

| Stack                       | Sisältö                                                                                          |
| --------------------------- | ------------------------------------------------------------------------------------------------ |
| `AccountSettings`           | Tilin laajuinen S3 Block Public Access                                                           |
| `GithubActions`             | GitHub Actionsin OIDC-roolit                                                                     |
| `Alarms`, `AlarmsUsEast1`   | Hälytysten SNS-topicit ja Slack-yhteys                                                           |
| `Dns`                       | Hakee käsin luodun Route53 hosted zonen. Ei luo resursseja.                                      |
| `LogGroups`                 | Sovelluksen log groupit, niiden KMS-avain ja lokeista lasketut hälytykset                        |
| `Network`                   | VPC, subnetit ja NAT gatewayt                                                                    |
| `Connections`               | Load balancerin, servicen ja tietokannan security groupit                                        |
| `Database`                  | Aurora PostgreSQL Serverless v2 -cluster                                                         |
| `Service`                   | ECS Fargate -service, load balancer, certificate, tehtäväpankin S3-bucket ja palvelun hälytykset |
| `Route53HealthChecks`       | Julkisen osoitteen health check                                                                  |
| `Backups`                   | AWS Backup plan tietokannalle                                                                    |
| `KoskiAuditLogsIntegration` | Auditlokin välitys KOSKI-järjestelmän tilille                                                    |

`AlarmsUsEast1` ja `Route53HealthChecks` ovat regionissa `us-east-1`, kaikki muu regionissa
`eu-west-1`. Util-tilillä on neljä stackia: `AccountSettings`, `GithubActions`, `Alarms` ja
`ImageBuilds`, jossa ECR repository on.

### Ajossa oleva palvelu

| Osa        | Toteutus                                                                                                             |
| ---------- | -------------------------------------------------------------------------------------------------------------------- |
| Sovellus   | Yksi ECS Fargate -task, 2 vCPU:ta ja 4 Gt muistia. Taskissa on sovelluskontti ja OpenTelemetry-kerääjä sen rinnalla. |
| Liikenne   | Julkinen load balancer, joka ohjaa HTTP:n HTTPS:ään. Certificate tulee ACM:stä.                                      |
| Tietokanta | Aurora PostgreSQL 16.4, Serverless v2. Private subnetissä, ja vain servicen security group pääsee siihen.            |
| Tiedostot  | S3-bucket `kitu-bucket-<ympäristö>` tehtäväpankille                                                                  |
| Lokit      | CloudWatch Logs: `KituService` ja `KituServiceAudit`                                                                 |
| Asetukset  | Ympäristömuuttujat task definitionissa: `SPRING_PROFILES_ACTIVE`, tietokannan osoite ja salaisuudet                  |

Ympäristöjen erot ovat tiedostossa `accounts.ts`:

| Ero                             | Untuva | QA  | Tuotanto             |
| ------------------------------- | ------ | --- | -------------------- |
| Availability zoneja             | 2      | 3   | 3                    |
| NAT gatewayja                   | 1      | 1   | 3                    |
| Tietokantainstansseja           | 1      | 1   | 2 (writer ja reader) |
| Tietokannan deletion protection | ei     | ei  | on                   |

### Image

`Dockerfile` on kaksivaiheinen: ensimmäinen vaihe kääntää sovelluksen Mavenilla ilman testejä, ja
toinen vaihe kopioi jar-tiedoston Amazon Corretto -pohjaimageen. Sovellus ajetaan ilman
pääkäyttäjän oikeuksia. Käyttöjärjestelmän päivitykset haetaan imagea rakennettaessa.

### Putken työt

| Työ                             | Tehtävä                                                 | Ajetaan                                                     |
| ------------------------------- | ------------------------------------------------------- | ----------------------------------------------------------- |
| `List changes`                  | Päättelee, mitä polkuja muutos koskee                   | aina                                                        |
| `Verified in merge queue`       | Tarkistaa, onko jono jo testannut tämän commitin        | aina                                                        |
| `Update tools cache if changed` | Asentaa työkalut välimuistiin, kun `.mise.toml` muuttuu | aina                                                        |
| `Server tests`                  | `mvn package`: käännös ja palvelintestit                | kun muutos koskee palvelinta                                |
| `Frontend tests`                | Playwright-testit                                       | kun muutos koskee palvelinta tai `e2e/`-hakemistoa          |
| `Check code formatting`         | `check-formatting.sh` ja `check-workflows.sh`           | PR:ssä ja jonossa                                           |
| `Infra lockfile in sync`        | `npm ci` hakemistossa `infra/`                          | PR:ssä ja jonossa                                           |
| `Build image`                   | Rakentaa imagen. Vie sen ECR:ään vain mainissa.         | jonossa ja mainissa, PR:ssä kun `Dockerfile` muuttuu        |
| `Util`, `Dev`, `Test`, `Prod`   | Deploy mainissa, diff PR:ssä                            | mainissa aina, PR:ssä kun muutos koskee `infra/`-hakemistoa |
| `Build documentation page`      | Julkaisee dokumentaatiosivuston                         | mainissa tuotannon deployn jälkeen                          |
| `Submit dependencies`           | Lähettää Maven-riippuvuudet GitHubin riippuvuuskaavioon | mainissa                                                    |

Pakolliset tarkistukset ovat `Server tests`, `Frontend tests`, `Check code formatting`,
`Infra lockfile in sync`, `Build image` ja `Update tools cache if changed`.

### Käyttöoikeudet ja salaisuudet

GitHub Actions ei säilytä AWS-avaimia. Jokaisella tilillä on kaksi roolia, joihin GitHub
kirjautuu OIDC:llä (`infra/lib/github-actions-stack.ts`):

| Rooli                           | Kuka saa käyttää                                                         | Mitä saa tehdä                                                                                        |
| ------------------------------- | ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------- |
| `kitu-github-actions-role`      | Työ, joka käyttää tilin GitHub-ympäristöä. Util-tilillä myös mainin työ. | Deployata CDK:n rooleilla, seurata lokia, ajaa viikkotarkistuksen. Util-tilillä viedä imagen ECR:ään. |
| `kitu-github-actions-diff-role` | PR:n työ                                                                 | Lukea tilin CloudFormation-templatet                                                                  |

Sovelluksen salaisuudet ovat kunkin tilin Secrets Managerissa, ja ECS antaa ne kontille
ympäristömuuttujina taskin käynnistyessä. CDK ei luo niitä, vaan ne tehdään käsin:
`kielitesti-token`, `palvelukayttaja-password`, `palvelukayttaja-oauth-password`, `yki-api-user`
ja `yki-api-password` sekä QA:ssa `tolgee-api-key`. Tietokannan salasanan CDK luo itse.

Osa asetuksista ei ole koodissa vaan GitHubin ja AWS:n asetuksissa:

| Asetus                                                                                                                  | Missä                                         |
| ----------------------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| Merge queue ja pakolliset tarkistukset                                                                                  | GitHub: repositorion ruleset `Main`           |
| Ympäristöjen `Util`, `dev`, `test` ja `prod` haararajaus (vain `main`) sekä muuttujat `ACCOUNT_ID` ja `ENVIRONMENT_URL` | GitHub: Settings → Environments               |
| `SLACK_WEBHOOK_URL`                                                                                                     | GitHub: repositorion salaisuus                |
| Route53 hosted zone                                                                                                     | AWS: jokaisella ympäristötilillä, luotu käsin |
| Sovelluksen salaisuudet                                                                                                 | AWS: jokaisen ympäristötilin Secrets Manager  |
| CDK:n bootstrap                                                                                                         | AWS: jokaisella tilillä                       |

## 5. Ansat ja päätökset

Jokaisesta kohdasta kerrotaan, mitä ei saa rikkoa ja miksi, sekä tarvittaessa, miten toimitaan.

### Poistettu stack poistetaan myös tileiltä

- **Sääntö:** kun poistat stackin koodista tai nimeät sen uudelleen, poista vanha CloudFormation-stack
  jokaiselta tililtä samassa muutoksessa.
- **Miksi:** CDK ei poista stackia, joka katoaa koodista. Stack jää tilille, eikä mikään enää päivitä
  sen resursseja, esimerkiksi Lambda-funktioiden runtimeja.
- **Miten:** poista stack AWS-konsolista jokaiselta tililtä, jolla se on:
  1. Kirjaudu tilille ja valitse oikeasta yläkulmasta region. Useimmat stackit ovat regionissa
     `eu-west-1`, `AlarmsUsEast1` ja `Route53HealthChecks` regionissa `us-east-1`.
  2. Avaa CloudFormation → Stacks ja valitse poistettava stack, esimerkiksi `Dev-Bastion`.
  3. Katso Resources-välilehdeltä, mitä stack sisältää. Resurssi, jonka removal policy on
     `RETAIN` (esimerkiksi S3-bucket tai KMS-avain), jää tilille stackin poiston jälkeen, ja siitä
     päätetään erikseen.
  4. Valitse Delete ja vahvista. Tila on `DELETE_IN_PROGRESS`, kunnes stack katoaa listalta.
  5. Jos tilaksi jää `DELETE_FAILED`, Events-välilehti kertoo, mikä resurssi esti poiston. Jos
     syy on toisen stackin käyttämä export, poista ensin sitä käyttävä stack.
  6. Toista muilla tileillä.

  Saman voi tehdä komentoriviltä:
  `aws cloudformation delete-stack --stack-name Dev-Bastion --region eu-west-1 --profile oph-ktr-dev`.
  Varmista lopuksi viikkotarkistuksella, ettei tileille jäänyt orpoja stackeja: GitHub → Actions →
  `AWS audit` → Run workflow.

### Lambda-runtimea ei kiinnitetä

- **Sääntö:** Lambda-funktiot käyttävät arvoa `Runtime.NODEJS_LATEST`. Älä vaihda sitä kiinteään
  versioon.
- **Miksi:** arvo seuraa `aws-cdk-lib`-kirjaston versiota, jonka Renovate päivittää. Jokainen
  deploy pitää runtimen ajan tasalla ilman käsityötä.
- **Miten:** uusi Lambda tehdään kuten nykyiset: `NodejsFunction`, jolle annetaan
  `runtime: Runtime.NODEJS_LATEST` (malli tiedostossa `koski-audit-logs-integration-stack.ts`).
  Jos AWS varoittaa vanhenevasta runtimesta, etsi viikkotarkistuksella orpo stack äläkä muuta
  koodia.

### Migraation on toimittava vanhan version kanssa

- **Sääntö:** tietokantamigraatio ei saa rikkoa edellistä sovellusversiota.
- **Miksi:** uusi task ajaa migraatiot käynnistyessään, ja vanha task palvelee liikennettä
  samaan aikaan. Jos uusi versio ei käynnisty, vanha versio jää ajoon jo migroitua tietokantaa
  vasten.
- **Miten:** tee rikkova muutos kahdessa PR:ssä. Ensimmäinen lisää uuden sarakkeen tai taulun ja
  koodin, joka ei enää käytä vanhaa. Toinen poistaa vanhan sarakkeen tai taulun vasta, kun
  ensimmäinen on tuotannossa.

### Salaisuus luodaan ennen deployta

- **Sääntö:** kun lisäät Service-stackiin uuden salaisuuden, luo se ensin käsin jokaisen ympäristön
  Secrets Manageriin.
- **Miksi:** ECS hakee salaisuudet taskin käynnistyessä. Jos salaisuus puuttuu, uusi task ei
  käynnisty ja deploy epäonnistuu.
- **Miten:** tee jokaisella ympäristötilillä (Dev, Test, Prod) regionissa `eu-west-1`:
  1. Avaa AWS-konsolissa Secrets Manager → Store a new secret.
  2. Valitse Other type of secret ja Plaintext, ja korvaa kentän sisältö pelkällä salaisuuden
     arvolla.
  3. Anna nimi täsmälleen samana kuin koodissa, esimerkiksi `kielitesti-token`.

  Lisää salaisuus vasta sen jälkeen `service-stack.ts`-tiedoston `secrets`-lohkoon ja viittaa
  sen ympäristömuuttujaan sovelluksen asetuksissa (`${KIELITESTI_TOKEN}`).

### Deploy-työn ehto tarkistaa riippuvuuden tuloksen itse

- **Sääntö:** deploy-ketjun töiden `if`-ehdoissa on `!cancelled()` ja riippuvuuden
  `result == 'success'`. Älä korvaa niitä oletusehdolla.
- **Miksi:** testityöt voivat olla ohitettuja. Oletusehdolla ohitettu riippuvuus ohittaisi myös
  kaikki sitä seuraavat työt, eli koko deploy-ketjun.
- **Miten:** kun lisäät ketjuun työn, kopioi ehto edelliseltä työltä:
  `if: ${{ !cancelled() && needs.<edellinen>.result == 'success' }}`.

### `needs`-viittauksen kohde on oltava `needs`-listalla

- **Sääntö:** kun työn ehto viittaa toiseen työhön (`needs.<työ>`), lisää se työn `needs`-listalle
  ja aja `./scripts/check-workflows.sh`.
- **Miksi:** GitHub ei pidä puuttuvaa työtä virheenä, vaan viittaus on tyhjä ja ehto jää
  toteutumatta. `actionlint` huomaa tämän.

### `merge_group`-käynnistin ja Renovaten `platformAutomerge` pysyvät

- **Sääntö:** älä poista `build.yml`-tiedostosta käynnistintä `merge_group` äläkä
  Renovaten asetuksista arvoa `platformAutomerge: true`.
- **Miksi:** ilman käynnistintä pakolliset tarkistukset eivät raportoi jonossa, eikä mikään pääse
  mainiin. Ilman jälkimmäistä Renovate yrittää yhdistää PR:n ohi jonon, ja GitHub hylkää sen.
- **Miten:** kun muutat `build.yml`-tiedoston `on:`-lohkoa tai töiden nimiä, seuraa oman PR:si
  kulku jonon läpi. Pakollisten tarkistusten nimet ovat rulesetissä `Main` (GitHub → Settings →
  Rules → Rulesets), ja työn nimen muutos on tehtävä myös sinne.

### Diff-työllä ei ole GitHub-ympäristöä

- **Sääntö:** älä lisää `_deploy-env.yml`-tiedoston `diff`-työlle `environment`-asetusta äläkä
  siirrä sitä `deploy`-työn `concurrency`-ryhmään.
- **Miksi:** ympäristö antaisi PR:n koodille deploy-roolin. Yhteisessä ryhmässä uusi diff voisi
  perua käynnissä olevan deployn.

### OIDC trust policy on täsmällinen

- **Sääntö:** roolien trust policyissa on tarkat arvot, ja ympäristön nimi kirjoitetaan kuten
  workflow-tiedostossa (`Dev`, ei `dev`). Älä väljennä ehtoja jokerimerkeillä.
- **Miksi:** vertailu erottaa isot ja pienet kirjaimet. Putki päivittää trust policyn roolilla
  itsellään, joten virhe näkyy vasta seuraavassa ajossa, jolloin putki ei enää pääse tilille.
- **Miten:** jos putki ei enää pääse tilille (`AssumeRoleWithWebIdentity` epäonnistuu), korjaa
  koodi ja deployaa stack omalta koneelta tilin ylläpitäjän profiililla:
  `cd infra && TAG=$(git rev-parse main) AWS_PROFILE=oph-ktr-dev npx cdk deploy --exclusively 'Dev/GithubActions'`.

### Route53 hosted zone ei kuulu CDK-appiin

- **Sääntö:** älä siirrä ympäristön Route53 hosted zonea CDK:n hallintaan.
- **Miksi:** CDK ei voi poistaa resurssia, jota se ei omista. `Dns`-stack ja Service-stack vain
  hakevat hosted zonen nimellä.

### Tuotannon vikasietoisuudesta ei säästetä

- **Sääntö:** tuotannon tietokannan reader-instanssi ja kolme NAT gatewayta pysyvät.
- **Miksi:** untuvalla ja QA:lla kustannuksia on karsittu, koska niiden ei tarvitse kestää
  availability zonen menetystä. Tuotannossa saatavuus menee säästön edelle.

### `infra/README.md` päivitetään samassa commitissa

- **Sääntö:** kun muutat stackeja, rooleja, tilien välisiä yhteyksiä tai käsin tehtäviä
  esivaatimuksia, päivitä `infra/README.md`.
- **Miksi:** se on infran ainoa tarkka kuvaus, ja osa asetuksista on koodin ulkopuolella.

## 6. Ylläpito

Hälytykset, lokit ja riippuvuuspäivitykset käsitellään sarjan seuraavassa osassa. Tässä on putkea
ja infran muutoksia koskeva osa.

### Mistä näkee, mitä tapahtuu

| Mitä haluat tietää                 | Mistä                                                                                        |
| ---------------------------------- | -------------------------------------------------------------------------------------------- |
| Onko commit tuotannossa            | GitHub → Actions → `Build`: commitin ajo ja sen työ `Prod / deploy`                          |
| Mikä versio ympäristössä on ajossa | ECS-konsoli: servicen taskin imagen tagi on commitin SHA                                     |
| Mitä infra-PR muuttaa              | PR:n kommentit, yksi jokaisesta tilistä                                                      |
| Miksi deploy epäonnistui           | Deploy-työn loki. Tarkemmin CloudFormation-konsolin stackin eventit ja ECS-servicen eventit. |
| Onko jonossa PR:iä                 | GitHub: repositorion merge queue -sivu                                                       |
| Onko tileillä orpoja stackeja      | GitHub → Actions → `AWS audit`, ajetaan maanantaisin                                         |

### Tavalliset tilanteet

- **"Menikö muutokseni tuotantoon?"** Avaa commitin `Build`-ajo. Jos `Prod` on vihreä, muutos on
  tuotannossa.
- **"Deploy epäonnistui untuvalla."** QA ja tuotanto ovat edellisessä versiossa. Lue työn loki,
  korjaa syy uudella PR:llä tai käynnistä epäonnistunut työ uudelleen, jos syy oli ohimenevä.
- **"Sovellus tarvitsee uuden salaisuuden."** Luo salaisuus jokaisen ympäristötilin Secrets
  Manageriin, lisää se Service-stackin `secrets`-lohkoon ja sovelluksen asetuksiin sekä listaan
  tiedostoissa `infra/README.md` ja `README.md`.
- **"Tarvitsen uuden ympäristökohtaisen asetuksen."** Sovelluksen asetus kuuluu tiedostoon
  `application-<profiili>.properties`, infran asetus tiedostoon `accounts.ts`.
- **"PR on jumissa jonossa."** Katso jonon ajon tarkistukset. Jos pakolliset tarkistukset eivät
  raportoi lainkaan, varmista, että `build.yml`-tiedostossa on käynnistin `merge_group`.

### Käsin tehtävät toimet

| Toimi                                 | Miten                                                                                                        |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Deploy uudelleen                      | Käynnistä epäonnistunut työ uudelleen `Build`-ajosta                                                         |
| Yhden ympäristön tai stackin deploy   | GitHub → Actions → `Deploy` → Run workflow haarasta `main`: valitse ympäristö ja stackit (oletus `**`)       |
| Deploy omalta koneelta                | `cd infra && TAG=$(git rev-parse main) npx cdk deploy --exclusively 'Dev/**'` kyseisen tilin AWS-profiililla |
| Diff omalta koneelta                  | `cd infra && npm run diff/dev`                                                                               |
| Orpojen stackien tarkistus            | `TAG=$(git rev-parse main) AWS_PROFILE=<profiili> infra/scripts/audit-deployed-stacks.sh`                    |
| AWS-profiilien asetus omalle koneelle | `./scripts/ensure_aws_profiles.sh`                                                                           |

`TAG`in on osoitettava mainin committiin, koska image on ECR:ssä vain niistä.

## 7. Kokeile itse

Harjoitukset ajetaan omalla koneella ilman AWS-tunnuksia. Mikään niistä ei kosketa AWS-tileihin
eikä GitHubiin. Tarvitset Dockerin ja repositorion työkalut (`mise install`).

### Synth: mitä stackeja sovelluksessa on

```shell
cd infra
npm ci

# Luettele stackit. TAG voi olla mikä tahansa merkkijono, koska imagea ei haeta.
TAG=demo npx cdk list --no-lookups

# Tuota CloudFormation-templatet
TAG=demo npx cdk synth --no-lookups --quiet -o /tmp/cdk-ennen
node scripts/cdk-app-inventory.mjs /tmp/cdk-ennen | sort
```

- `cdk list` näyttää 43 stackia: neljä Util-tilille ja 13 kullekin ympäristölle.
- `cdk-app-inventory.mjs` näyttää saman listan tilin ja regionin kanssa. Tätä listaa viikkotarkistus
  vertaa tilien stackeihin.
- Templatet ovat hakemistoissa `/tmp/cdk-ennen/assembly-<Stage>/`.

Katso, miten ympäristöt eroavat toisistaan:

```shell
for e in Dev Test Prod; do
  echo "$e: tietokantainstansseja $(jq '[.Resources[] | select(.Type == "AWS::RDS::DBInstance")] | length' /tmp/cdk-ennen/assembly-$e/${e}Database*.template.json)," \
    "NAT gatewayja $(jq '[.Resources[] | select(.Type == "AWS::EC2::NatGateway")] | length' /tmp/cdk-ennen/assembly-$e/${e}Network*.template.json)"
done
```

Tulos on 1 ja 1 untuvalle ja QA:lle, 2 ja 3 tuotannolle.

### Muutos ja sen diff

Vaihda tiedostossa `infra/lib/service-stack.ts` arvo `memoryLimitMiB: 4096` arvoksi `8192` ja
tuota templatet uudelleen:

```shell
TAG=demo npx cdk synth --no-lookups --quiet -o /tmp/cdk-jalkeen
diff -rq /tmp/cdk-ennen /tmp/cdk-jalkeen | grep template
diff /tmp/cdk-ennen/assembly-Dev/DevService*.template.json /tmp/cdk-jalkeen/assembly-Dev/DevService*.template.json
```

Muutos näkyy kolmessa templatessa, jokaisen ympäristön Service-stackissa, ja ero on yksi rivi:
`"Memory": "4096"` → `"8192"`. Saman eron `cdk diff` kirjoittaisi PR:n kommentiksi jokaisesta
tilistä. Peru muutos lopuksi: `git checkout lib/service-stack.ts`.

### Rikkinäinen workflow

Poista tiedostosta `.github/workflows/build.yml` työn `deploy_dev` `needs`-listalta rivi
`- list_changes` ja aja tarkistus repositorion juuressa:

```shell
./scripts/check-workflows.sh
```

`actionlint` ilmoittaa: `property "list_changes" is not defined in object type {…}`. GitHub ei
ilmoittaisi mitään, vaan PR:n diffit jäisivät ajamatta. Peru muutos:
`git checkout .github/workflows/build.yml`.

### Image omalla koneella

Rakenna image samalla tavalla kuin putki ja aja se paikallista tietokantaa vasten:

```shell
docker compose up -d db
docker compose exec -T db psql -U kitu -d postgres -c 'CREATE DATABASE "kitu-perehdytys"'

docker build --build-arg OS_PATCH_DATE=$(date -u +%F) -t kitu:perehdytys .

docker run --rm --name kitu-perehdytys -p 8081:8080 \
  --add-host=host.docker.internal:host-gateway \
  -e SPRING_PROFILES_ACTIVE=local,local-opintopolku \
  -e SPRING_DATASOURCE_URL='jdbc:postgresql://host.docker.internal:5432/kitu-perehdytys?stringtype=unspecified' \
  kitu:perehdytys
```

Toisessa ikkunassa:

```shell
curl http://localhost:8081/kielitutkinnot/actuator/health
docker exec kitu-perehdytys id
```

- Kontti ajaa käynnistyessään migraatiot tyhjään tietokantaan, kuten uusi task deployssa.
- Health check vastaa `{"groups":["liveness","readiness"],"status":"UP"}`. Samaa osoitetta
  load balancer kutsuu ennen kuin se ohjaa liikenteen uudelle taskille.
- `id` näyttää käyttäjän `app` (10001), ei pääkäyttäjää.
- Sovellus aukeaa osoitteessa `http://localhost:8081/kielitutkinnot`.

Lopuksi pysäytä kontti (Ctrl-C) ja siivoa:

```shell
docker compose exec -T db psql -U kitu -d postgres -c 'DROP DATABASE "kitu-perehdytys"'
docker rmi kitu:perehdytys
```

### Kokeiltavaa itse

- Vaihda tiedostossa `accounts.ts` untuvan `natGateways` arvoksi 2 ja katso, mitkä resurssit
  Network-stackin templateen tulevat lisää.
- Avaa GitHubista jonkin infra-PR:n kommentit ja vertaa niitä siihen, mitä PR muutti.
- Avaa viimeisin mainin `Build`-ajo ja katso, mitkä työt ohitettiin ja miksi.

## 8. Lisälukemista

Dokumentaatio:

- `infra/README.md`: stackit, roolit, hälytysten kulku ja käsin tehtävät esivaatimukset tarkasti
- [Ylläpito ja havainnointi](../technical/yllapito.md): lokit, hälytykset, varmuuskopiot ja
  palautustesti
- [Arkkitehtuuri](../technical/arkkitehtuuri.md): repositorion rakenne ja Spring-profiilit
- `CLAUDE.md`, luku "Deployments": putken ehdot, merge queue ja Renovate perusteluineen

Tiedostot, joista näkee toiminnan:

| Aihe                                   | Tiedosto                                                                    |
| -------------------------------------- | --------------------------------------------------------------------------- |
| Putken työt ja niiden ehdot            | `.github/workflows/build.yml`                                               |
| Deploy ja diff                         | `.github/workflows/_deploy-env.yml`                                         |
| Ympäristön stackit ja riippuvuudet     | `infra/lib/environment-stage.ts`                                            |
| OIDC-roolit ja niiden trust policyt    | `infra/lib/github-actions-stack.ts`                                         |
| Service, load balancer ja salaisuudet  | `infra/lib/service-stack.ts`                                                |
| Workflow-tiedostojen tarkistus         | `scripts/check-workflows.sh`                                                |
| Viikkotarkistus                        | `infra/scripts/audit-deployed-stacks.sh`, `.github/workflows/aws-audit.yml` |
| YKI-suoritusilmoitusten Lambdan testit | `infra/test/yki-suoritus-notifications.test.ts`                             |
