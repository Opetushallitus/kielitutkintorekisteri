# Ylläpito ja havainnointi

Kielitutkintorekisterin (kitu) ympäristöjen valvontaan, deployaukseen ja salaisuuksien hallintaan
liittyvät käytännöt.

## Havainnointi (observability)

### Trace-data: OpenTelemetry → Jaeger

- Sovellus käyttää `spring-boot-starter-opentelemetry`-startteria ja eksplisiittistä
  `opentelemetry-spring-boot-autoconfigure`-riippuvuutta; jälkimmäinen tuo `@WithSpan`-aspectin,
  jonka pelkkä starter jättää pois.
- Spanit luodaan `tracer.spanBuilder(...).use { … }` -patternilla (`observability/`-paketin
  extension-funktiot).
- Paikallinen Jaeger nousee `docker-compose.yml`:stä, käyttöliittymä portissa `16686`.
  AWS-ympäristöissä ECS-tehtävän ADOT-sivuvaunu (collector) vie tracet X-Rayhin ja
  Transaction Searchiin ja muutaman valitun sovellusmetriikan CloudWatchiin (EMF); ks.
  `infra/README.md`.

### Strukturoidut lokit

Lokit tulostetaan ECS-formaatissa (Elastic Common Schema) CloudWatch Logsin lokiryhmään
`KituService`, jossa niitä voi kysellä Logs Insightsilla; `auditlogs/` kirjoittaa auditlokin
omaan lokiryhmäänsä. Sovelluksen lokiryhmät on salattu ympäristön omalla KMS-avaimella
`alias/kitu/logs` (ks. `infra/README.md`). Paikallisesti `humanlog` muuntaa ECS-JSON-rivit luettavaksi —
`start_local_server.sh` käärii sen automaattisesti `spring-boot:run`in ympärille.

### Hälytykset

- Slack-yhteys on AWS Chatbot (`infra/lib/alarms-stack`), ei webhookia.
- CloudWatch-hälytykset määritellään niitä koskevissa pinoissa: `service-stack` (5xx, CPU,
  muisti), `log-groups-stack` (lokivirheet ja varoitukset, YKI-suoritusilmoitukset) ja
  `route53-health-checks-stack` (health check). `alarms-stack` omistaa SNS-aiheet ja
  Slack-yhteyden.
- AWS Health -tapahtumat reititetään samaan Slack-kanavaan `alarms-stack`in
  EventBridge-säännöllä.

## Salaisuudet

- **Älä koskaan tallenna salaisuuksia lähdekoodiin.**
- Paikallinen kehitys hakee salaisuudet AWS Secrets Managerista
  `scripts/ensure_aws_secrets.sh`-skriptillä, jota `./scripts/start_local_env.sh` kutsuu
  automaattisesti.
- Manuaalisesti perustettavat salaisuudet per AWS-tili on lueteltu pää-README:ssä. Lista vastaa
  `infra/lib/service-stack.ts`:n `secrets`-lohkoa — pidä ne synkassa.

## AWS-tilit ja roolit

| Tili     | ID             | Käyttötarkoitus                            |
| -------- | -------------- | ------------------------------------------ |
| **Util** | `961341524988` | Yhteinen ECR-repo + GitHub Actions -roolit |
| **Dev**  | `682033502734` | Untuva-ympäristö                           |
| **Test** | `961341546901` | QA-ympäristö                               |
| **Prod** | `515966535475` | Tuotanto                                   |

mise asettaa oletukseksi `AWS_PROFILE=oph-ktr-dev`; profiilit konfiguroidaan komennolla
`scripts/ensure_aws_profiles.sh`.

## Deploy-putki

`main`-haaran päivitykset ajavat `.github/workflows/build.yml`-workflowin:

1. **`server_tests` + `frontend_tests` + `lint`** rinnakkain.
2. **`build_image`** — Docker-kuva Util-tilin ECR-repoon tagilla `${git sha}`.
3. **`deploy_util` → `deploy_dev` → `deploy_test` → `deploy_prod`** — kukin kutsuu yhteistä
   `_deploy-env.yml`-workflowia ympäristöparametrilla.
4. **`build_docs`** — rakentaa dokumentaatiosivuston (tämä sivu mukaan lukien) ja deployaa sen
   GitHub Pagesiin.

Manuaalinen deploy paikallisesti:

```shell
cd infra
npm run deploy/dev   # = TAG=$(git rev-parse main) npx cdk deploy --exclusively 'Dev/**'
```

`TAG`in on osoitettava committiin, jonka image löytyy ECR:stä — käytännössä `main`iin, koska
imaget rakennetaan vain siitä.

### Infrastruktuurin muutokset

`infra/lib/` on AWS CDK -pohjainen TypeScript-sovellus. **Muista päivittää `infra/README.md`
samassa committissa**, kun lisäät tai poistat stackeja tai muutat IAM-identiteettejä,
ristiintilien viittauksia, manuaalisia esivaatimuksia (DNS-vyöhykkeet, salaisuudet, KOSKI-puolen
resurssit) tai Slack-/hälytysputkea.

## Tietokannan ylläpito

- Migraatiot ajetaan automaattisesti käynnistyksessä Flywayn kautta. V-numeroiden aukot ovat
  tahallisia — älä käytä ohitettuja numeroita uudelleen.
- Skeeman dokumentaatio generoidaan SchemaSpy-työkalulla `build_docs`-vaiheessa (`docs/build.sh`).

### Varmuuskopiot

Tietokannasta on jokaisessa ympäristössä kaksi toisistaan riippumatonta varmuuskopiota:

- **AWS Backup** (`infra/lib/backups-stack.ts`) ottaa Aurora-klusterista päivittäisen, viikoittaisen
  ja kuukausittaisen tilannekuvan ja säilyttää niitä viisi vuotta.
- **Auroran omat automaattiset varmuuskopiot** mahdollistavat palautuksen mihin tahansa hetkeen,
  mutta vain vuorokauden ajalta.

### Varmuuskopion palautustesti

Testi palauttaa AWS Backupin uusimman palautuspisteen **uuteen, väliaikaiseen klusteriin**
varsinaisen klusterin rinnalle, tarkistaa datan kyselyillä ja poistaa klusterin. Varsinaiseen
klusteriin ei kosketa, eikä sovellus huomaa testiä. Ohje on ajettu Dev-tilillä 30.11.2026.

Komennot ajetaan kohdetilin AWS CloudShellissa (tai paikallisesti kyseisen tilin profiililla).
Tuotannossa väliaikainen klusteri sisältää tuotannon henkilötiedot, joten se poistetaan heti
tarkistuksen jälkeen.

**1. Hae lähtötiedot**

```shell
export AWS_REGION=eu-west-1
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
VAULT=$(aws backup list-backup-vaults \
  --query "BackupVaultList[?contains(BackupVaultName,'BackupsBackupVault')].BackupVaultName | [0]" --output text)
CLUSTER=$(aws rds describe-db-clusters \
  --query "DBClusters[?contains(DBClusterIdentifier,'-database-dbstack')].DBClusterIdentifier | [0]" --output text)
DATABASE=$(aws rds describe-db-clusters --db-cluster-identifier "$CLUSTER" \
  --query 'DBClusters[0].DatabaseName' --output text)
SECRET=$(aws secretsmanager list-secrets \
  --query "SecretList[?starts_with(Name,'DbStackSecret')].ARN | [0]" --output text)
RECOVERY_POINT=$(aws backup list-recovery-points-by-backup-vault --backup-vault-name "$VAULT" \
  --by-resource-type Aurora \
  --query 'reverse(sort_by(RecoveryPoints,&CreationDate))[0].RecoveryPointArn' --output text)
TEST_CLUSTER=kitu-restore-test
echo "$ACCOUNT $VAULT $CLUSTER $DATABASE $RECOVERY_POINT"
```

Tarkista tulosteesta, että tili on se, jossa aiot testata.

**2. Varmista palautusrooli**

Varmuuskopiosuunnitelman oma rooli saa vain ottaa varmuuskopioita. Palautukseen tarvitaan rooli,
jolla on `AWSBackupServiceRolePolicyForRestores`:

```shell
aws iam list-attached-role-policies --role-name AWSBackupDefaultServiceRole \
  --query 'AttachedPolicies[].PolicyName' --output text
```

Jos roolia ei ole, AWS Backup -konsoli luo sen, kun palautuksen aloittaa konsolista ja valitsee
roolikohtaan "Default role". Sen jälkeen voi jatkaa tästä ohjeesta.

**3. Käynnistä palautus**

Palautuspisteen mukana on tallessa alkuperäisen klusterin asetukset (aliverkkoryhmä,
suojausryhmä, KMS-avain). Niistä vaihdetaan vain klusterin nimi.

```shell
aws backup get-recovery-point-restore-metadata --backup-vault-name "$VAULT" \
  --recovery-point-arn "$RECOVERY_POINT" --query RestoreMetadata --output json |
  jq --arg name "$TEST_CLUSTER" \
    'del(.["aws:backup:request-id"], .["InformationalOnly:StorageEncrypted"]) | .DBClusterIdentifier=$name' \
    > restore-metadata.json

JOB=$(aws backup start-restore-job --recovery-point-arn "$RECOVERY_POINT" --resource-type Aurora \
  --iam-role-arn "arn:aws:iam::$ACCOUNT:role/service-role/AWSBackupDefaultServiceRole" \
  --metadata file://restore-metadata.json --query RestoreJobId --output text)

aws backup describe-restore-job --restore-job-id "$JOB" --query '[Status,StatusMessage]' --output text
```

Toista viimeistä komentoa, kunnes tila on `COMPLETED`. Valmistumisesta tulee ilmoitus myös
hälytyskanavalle.

**4. Lisää klusteriin instanssi ja avaa Data API**

AWS Backup palauttaa Aurorasta pelkän klusterin: siinä ei ole yhtään instanssia, ei Serverless v2
-kapasiteettirajoja eikä Data APIa. Ilman instanssia dataa ei voi lukea, joten pelkkä onnistunut
palautustyö ei vielä todista mitään.

```shell
aws rds modify-db-cluster --db-cluster-identifier "$TEST_CLUSTER" --apply-immediately \
  --serverless-v2-scaling-configuration MinCapacity=0.5,MaxCapacity=2
aws rds wait db-cluster-available --db-cluster-identifier "$TEST_CLUSTER"

aws rds create-db-instance --db-instance-identifier "$TEST_CLUSTER-writer" \
  --db-cluster-identifier "$TEST_CLUSTER" --engine aurora-postgresql \
  --db-instance-class db.serverless --no-publicly-accessible
aws rds wait db-instance-available --db-instance-identifier "$TEST_CLUSTER-writer"

TEST_CLUSTER_ARN=$(aws rds describe-db-clusters --db-cluster-identifier "$TEST_CLUSTER" \
  --query 'DBClusters[0].DBClusterArn' --output text)
aws rds enable-http-endpoint --resource-arn "$TEST_CLUSTER_ARN"
```

Data API avataan omalla `enable-http-endpoint`-komennollaan: `modify-db-cluster`in
`--enable-http-endpoint`-valitsin ei tee Serverless v2 -klusterille mitään eikä anna virhettä.
Avaaminen kestää noin minuutin, ja siihen asti kyselyt vastaavat `HttpEndpointNotEnabledException`.

**5. Tarkista data**

Palautettu klusteri käyttää samoja tunnuksia kuin alkuperäinen, joten varsinaisen klusterin
salaisuus kelpaa sellaisenaan.

```shell
QUERY="select
  (select max(version::int) from flyway_schema_history where success) as flyway,
  (select count(*) from yki_suoritus) as yki,
  (select max(last_modified) from yki_suoritus) as yki_latest,
  (select count(*) from vkt_suoritus) as vkt,
  (select count(*) from koto_suoritus) as koto,
  (select count(*) from yki_arvioija) as arvioijat,
  (select max(time_started) from scheduled_execution_logs) as latest_run"

aws rds-data execute-statement --resource-arn "$TEST_CLUSTER_ARN" --secret-arn "$SECRET" \
  --database "$DATABASE" --sql "$QUERY" --format-records-as JSON \
  --query formattedRecords --output text | jq .
```

Aja sama kysely vertailuksi varsinaiseen klusteriin vaihtamalla `--resource-arn`iin sen ARN.
Palautus on kunnossa, kun

- `flyway` on sama kuin varsinaisessa klusterissa (tai se versio, joka oli käytössä tilannekuvan
  hetkellä),
- rivimäärät ovat samaa luokkaa kuin varsinaisessa klusterissa ja
- `latest_run` on hieman ennen tilannekuvan ottohetkeä. Tietokannan ajat ovat UTC-aikaa.

Tilannekuvan todellinen ottohetki ei ole palautuspisteen `CreationDate`, joka on varmuuskopiotyön
ajastettu alkamisaika. Dev-tilin testissä tilannekuva oli otettu 2 h 23 min sen jälkeen.
Todellisen hetken näkee näin:

```shell
aws rds describe-db-cluster-snapshots --db-cluster-snapshot-identifier "${RECOVERY_POINT##*cluster-snapshot:}" \
  --query 'DBClusterSnapshots[0].SnapshotCreateTime' --output text
```

**6. Poista väliaikainen klusteri**

```shell
aws rds delete-db-instance --db-instance-identifier "$TEST_CLUSTER-writer" --skip-final-snapshot
aws rds delete-db-cluster --db-cluster-identifier "$TEST_CLUSTER" --skip-final-snapshot \
  --delete-automated-backups
aws rds wait db-cluster-deleted --db-cluster-identifier "$TEST_CLUSTER"

aws rds describe-db-clusters --query 'DBClusters[].DBClusterIdentifier' --output text
```

Viimeisen komennon tulosteessa saa olla enää vain varsinainen klusteri. Jos poisto hylätään
poistosuojan vuoksi, poista suoja ensin testiklusterilta komennolla
`aws rds modify-db-cluster --db-cluster-identifier "$TEST_CLUSTER" --no-deletion-protection --apply-immediately`.

## Päivittäiset eräajot

Ks. [Eräajot](../db-scheduler).
