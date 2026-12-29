# Perehdytys

Tämä osio on tarkoitettu kehittäjälle, joka ottaa Kielitutkintorekisterin (kitu) ylläpidon vastuulleen.
Lukijan oletetaan osaavan Kotlinia ja Spring Bootia, mutta ei tuntevan Opetushallituksen
kielitutkintoja eikä Kielitutkintorekisterin toteutusta.

Jokainen sivu on samalla tiedonjakosession runko: pääotsikot ovat session agendakohdat. Sivun voi
lukea myös yksin ilman sessiota.

## Tutoriaalit

Suositeltu lukujärjestys:

1. [YKI-suoritukset](./yki-suoritukset.md) — yleisten kielitutkintojen suoritukset Solkista Kielitutkintorekisteriin
   ja edelleen KOSKI-järjestelmään ja ilmoittautumisjärjestelmään
2. [YKI-arvioijarekisteri](./yki-arvioijarekisteri.md) — YKI-arvioijat, arviointikaudet ja
   arvioijahakemukset sekä tietojen lähetys Solkiin
3. [VKT-suoritukset](./vkt-suoritukset.md) — valtionhallinnon kielitutkintojen ilmoittautumiset ja
   suoritukset KIOSista Kielitutkintorekisteriin, erinomaisen taitotason arviointi ja siirto
   KOSKI-järjestelmään
4. [Kotoutumiskoulutuksen päättötesti ja virheidenkäsittely](./koto-paattotesti.md) — päättötestin
   suoritukset Koealustalta Kielitutkintorekisteriin ja tuonnin virheiden käsittely
5. [Kotoutumiskoulutuksen tehtäväpankki](./koto-tehtavapankki.md) — päättötestin tehtäväpankkien
   haku Koealustalta, versiot S3:ssa ja tietokannassa sekä sisällön selaus
6. [Infra ja CI/CD](./infra-ja-cicd.md) — AWS-ympäristöt CDK-koodina ja putki, joka vie mainin
   muutokset untuvalle, QA:lle ja tuotantoon
7. [Operations: hälytykset, päivitykset ja jatkuva ylläpito](./operations.md) — käsikirja:
   mikä hoituu itsestään ja vaiheet hälytykseen, jumittuneeseen Renovate-PR:ään,
   tietokantakyselyyn, konfiguraation muutokseen ja pääsylokin tarkistukseen
8. [YKI-historiaviennit ja skriptien ajo CloudShellissä](./yki-historia-ja-cloudshell.md) — Solkin
   CSV-viennin tutkiminen, vertailu rekisteriin ja puuttuvien suoritusten siirto sekä ohjeet
   oman skriptin ajamiseen tuotannossa

## Tutoriaalin rakenne

Tutoriaalit noudattavat samaa runkoa, joka etenee toimialasta tekniikkaan ja tekniikasta
ylläpitoon:

1. **Mikä tämä on ja kuka tekee mitä** — toimiala ja osapuolet
2. **Sanasto** — termit, joita koodissa ja keskusteluissa käytetään
3. **Elinkaari** — mitä tiedolle tapahtuu alusta loppuun
4. **Tekninen yleiskuva** — paketit, taulut, rajapinnat, eräajot, käyttöoikeudet
5. **Ansat ja päätökset** — mitä ei saa rikkoa ja miksi
6. **Ylläpito** — mistä näkee mitä tapahtuu, tavalliset tukipyynnöt ja käsin tehtävät toimet
7. **Kokeile itse** — paikallinen ajo ja demo
8. **Lisälukemista** — muu dokumentaatio ja testit, joista näkee toiminnan esimerkkeinä

Kaksi sivua on poikkeuksia: Operations on käsikirja, jonka osiot ovat ylläpidon tavallisia
tehtäviä, ja YKI-historiaviennit etenee työvaiheiden järjestyksessä.

Sessiossa käydään läpi osiot 1–7. Koodin yksityiskohtiin, kuten luokasta luokkaan eteneviin
polkuihin, ei sessiossa ehditä, joten ne jäävät koodin ja testien luettaviksi.

Jokaisen tutoriaalin alussa on päivä, jolloin sitä on viimeksi päivitetty. Sivu kuvaa
Kielitutkintorekisterin tilaa tuona päivänä, joten sitä uudemmat muutokset on tarkistettava
koodista.

Luokat ja metodit mainitaan nimellä ilman rivinumeroita, ja paketit suhteessa hakemistoon
`server/src/main/kotlin/fi/oph/kitu/`.

## Sanasto: KIOS ja Kielitutkintorekisteri

KIOS-ilmoittautumisjärjestelmän koodi on englanninkielistä ja Kielitutkintorekisterin koodi
suomenkielistä, ja osa käsitteistä on rajattu järjestelmissä eri tavoin. Taulukot kertovat, mitä
toisen tiimin termi tarkoittaa omassa järjestelmässä. KIOSin termit ovat repositoriosta
[kieli-ja-kaantajatutkinnot](https://github.com/Opetushallitus/kieli-ja-kaantajatutkinnot)
(haara `dev`, hakemistot `backend/vkt`, `backend/yki` ja `frontend/packages`) sellaisina kuin ne
olivat 8.12.2026.

### Järjestelmät

| KIOSissa                                                   | Kielitutkintorekisterissä             | Huomio                                                                                                  |
| ---------------------------------------------------------- | ------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| register (`RegisterEnrollmentService`, `app.register.url`) | Kielitutkintorekisteri, koodissa kitu | KIOSin VKT-koodissa "register" tarkoittaa Kielitutkintorekisteriä, ei rekisteröitymistä.                |
| Kitu (`KituEvaluationState`)                               | Kielitutkintorekisteri                | KIOSin YKI-koodi käyttää nimeä Kitu.                                                                    |
| VKT, YKI (KIOSin sovellukset)                              | ilmoittautumisjärjestelmä, KIOS       | Paketti `ilmoittautumisjarjestelma/` on yhteys KIOSin YKI-sovellukseen. VKT-tiedot vastaanottaa `vkt/`. |
| clerk                                                      | virkailija                            |                                                                                                         |
| sync                                                       | tiedonsiirto, lähetys                 |                                                                                                         |

### VKT

| KIOSissa                                                 | KIOSin käyttöliittymässä                                         | Kielitutkintorekisterissä                                        | Huomio                                                                                                                                                                          |
| -------------------------------------------------------- | ---------------------------------------------------------------- | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Enrollment`                                             | ilmoittautuminen                                                 | ilmoittautuminen, `VktSuoritusEntity`                            | Vain erinomainen taitotaso. Tunniste on `ET-<id>`, Kielitutkintorekisterissä `KIOS:ET-<id>`.                                                                                    |
| `EnrollmentAppointment`                                  | ei vakiintunutta nimeä                                           | ilmoittautuminen, `VktSuoritusEntity`                            | Vain hyvä ja tyydyttävä taitotaso: tutkintosuorituksen vastaanottajan kanssa sovittu tutkinto. Tunniste on `HTT-<id>`. Kielitutkintorekisterissä molemmat ovat sama entiteetti. |
| `ExamEvent`, `ExaminerExamEvent`                         | tutkintotilaisuus                                                | ei vastinetta                                                    | Kielitutkintorekisteri saa tilaisuudesta vain päivän (`tutkintopaiva`), kielen ja hyvällä ja tyydyttävällä taitotasolla kunnan.                                                 |
| `ExamLevel.EXCELLENT`                                    | erinomainen taito                                                | taitotaso Erinomainen, `Koodisto.VktTaitotaso`                   | Rajapinnassa `erinomainen`. Koodissa ja keskusteluissa myös ET.                                                                                                                 |
| `ExamLevel.GOOD_AND_SATISFACTORY`                        | hyvä ja tyydyttävä taito                                         | taitotaso Hyvä ja tyydyttävä                                     | Rajapinnassa `hyvajatyydyttava`. Koodissa ja keskusteluissa myös HTT.                                                                                                           |
| `ExamLanguage` (`FI`, `SV`)                              | suomi, ruotsi                                                    | `Koodisto.Tutkintokieli` (`FIN`, `SWE`)                          | Rajapinnassa `FI` ja `SV`, tietokannassa ja sivujen osoitteissa `FIN` ja `SWE`.                                                                                                 |
| partial exam (`speakingPartialExam`, `PartialExamsDTO`)  | osakoe                                                           | osakoe, `VktOsakoe`                                              | Neljä samaa osakoetta samoilla suomenkielisillä nimillä.                                                                                                                        |
| `EnrollmentSkill` (`ORAL`, `TEXTUAL`, `UNDERSTANDING`)   | tutkinto: suullinen taito, kirjallinen taito, ymmärtämisen taito | kielitaito tai tutkinto, `VktTutkinto`, `Koodisto.VktKielitaito` | KIOSissa hakijan valinta ilmoittautuessa. Kielitutkintorekisteri ei saa valintaa, vaan päättelee kielitaidot osakokeista.                                                       |
| `Examiner`                                               | tutkintosuorituksen vastaanottaja, tutkinnon vastaanottaja       | suorituksen vastaanottaja, `suorituksenVastaanottaja`            | Kielitutkintorekisterissä vain henkilön OID. Tutoriaalit ja tietovirtakaaviot käyttävät lyhyempää muotoa.                                                                       |
| `Municipality`                                           | kunta                                                            | suorituspaikkakunta                                              | Kuntakoodi. KIOS ei lähetä sitä erinomaisella taitotasolla.                                                                                                                     |
| `EnrollmentGrade`, `EnrollmentGradeType`                 | arvosana                                                         | arvosana ja arviointipäivä, `VktArvionti`                        | KIOS tallentaa arvosanat vain hyvälle ja tyydyttävälle taitotasolle. Arviointipäivänä lähetetään arvosanarivin muokkauspäivä.                                                   |
| `EnrollmentGradeType.NOT_COMPLETED`                      | ei suoritettu                                                    | ei vastinetta                                                    | KIOS jättää tällaisen osakokeen pois lähetyksestä. Kielitutkintorekisterin "Ei suoritusta" on eri asia: virkailijan merkintä erinomaisen taitotason osakokeelle.                |
| `EnrollmentStatus`, `EnrollmentAppointmentStatus`        | ilmoittautumisen tila                                            | ei vastinetta                                                    | Maksun ja jonon tilat jäävät KIOSiin. Kielitutkintorekisterissä VKT-suorituksella ei ole tilaa.                                                                                 |
| contact request (`ContactAttachment`, `CONTACT_CREATED`) | yhteydenottopyyntö                                               | ei vastinetta                                                    |                                                                                                                                                                                 |
| `Person`                                                 | henkilö                                                          | suorittaja, `henkilo`                                            | Tunnistetaan oppijanumerolla (`oid`).                                                                                                                                           |

### YKI

Kielitutkintorekisteri ei saa YKI-suorituksia KIOSista vaan Solkista, ja lähettää KIOSiin vain
arvioinnin tilan. Sanasto koskee siksi tätä yhtä rajapintaa
(`POST /yki/v2/api/oauth2/registration/evaluation`).

| KIOSissa                                    | KIOSin käyttöliittymässä        | Kielitutkintorekisterissä                       | Huomio                                                                                                                        |
| ------------------------------------------- | ------------------------------- | ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `Registration`                              | ilmoittautuminen                | suoritus, `YkiSuoritusEntity`                   | KIOSissa voi olla saman tutkinnon osakokeille useita ilmoittautumisia. Kielitutkintorekisterin yksi tila päivittää ne kaikki. |
| `RegistrationEvaluation`, `EvaluationState` | tila                            | arviointitila, `Arviointitila`                  | Ks. tilojen taulukko alla.                                                                                                    |
| `RegistrationState`                         | ilmoittautumisen tila           | ei vastinetta                                   | Maksun ja perumisen tila. Arvioinnin tila kohdistuu vain ilmoittautumiseen, jonka tila on `COMPLETED` ("Maksanut").           |
| `ExamSession`                               | tutkintotilaisuus               | ei vastinetta                                   | Kielitutkintorekisterissä tilaisuudesta näkyvät tutkintopäivä, kieli, taso ja järjestäjä.                                     |
| `ExamDate`                                  | tutkintopäivä                   | tutkintopäivä, `tutkintopaiva`                  |                                                                                                                               |
| `Organizer`                                 | järjestäjä                      | järjestäjä, `jarjestajanTunnusOid`              |                                                                                                                               |
| `LevelCode` (`PERUS`, `KESKI`, `YLIN`)      | perustaso, keskitaso, ylin taso | `Tutkintotaso` (`PT`, `KT`, `YT`)               | KIOS muuntaa koodit vastaanottaessaan.                                                                                        |
| `LanguageCode` (`fin`, `swe`, …)            | tutkinnon kieli                 | `Tutkintokieli` (`FIN`, `SWE`, …)               | Rajapinnassa pienellä kirjoitettuna, sama kuin KIOSissa.                                                                      |
| `Subtest`, `PartialExamType`                | osakoe                          | osakoe, `TutkinnonOsa` (`PU`, `KI`, `TY`, `PY`) | KIOS ei käytä arvioinnin tilan mukana lähetettyä osakoelistaa ilmoittautumisen etsimiseen.                                    |
| `EvaluationOrder`, reassessment             | tarkistusarviointi              | tarkistusarviointi                              | KIOSissa tilaus ja maksu. Kielitutkintorekisteri saa tarkistusarvioinnin tiedot Solkista.                                     |
| participant                                 | osallistuja                     | suorittaja                                      |                                                                                                                               |

Arvioinnin tilat. Kielitutkintorekisteri lähettää oman `Arviointitila`nsa nimen, ja KIOS muuntaa
sen omaksi tilakseen (`EvaluationState.fromKituEvaluationState`):

| Kielitutkintorekisterin tila           | KIOSin tila           | Kansalaiselle KIOSissa    |
| -------------------------------------- | --------------------- | ------------------------- |
| `ILMOITTAUTUNUT`, `ARVIOITAVA`         | `EVALUATION_PENDING`  | Arviointi kesken          |
| `ARVIOITU`                             | `EVALUATION_COMPLETE` | Arviointi valmis          |
| `TARKISTUSARVIOITAVA`                  | `REVIEW_PENDING`      | Tarkistusarviointi kesken |
| `TARKISTUSARVIOITU`                    | `REVIEW_COMPLETE`     | Tarkistusarviointi kesken |
| `TARKISTUSARVIOINTI_HYVAKSYTTY`        | `REVIEW_FINALIZED`    | Tarkistusarviointi valmis |
| `EI_SUORITUSTA`                        | `NO_SHOW`             | Ei osallistunut           |
| `PERUTTU`                              | ei vastinetta         |                           |
| ei vastinetta (KIOSissa `UUSITTAVA`)   | `RETAKE_PENDING`      |                           |
| ei vastinetta (KIOSissa `KESKEYTETTY`) | `ABORTED`             | Suoritus keskeytetty      |

### Sanat, jotka johtavat harhaan

- **Ilmoittautuminen** on KIOSissa prosessi, jolla on maksun ja jonon tila. Kielitutkintorekisterin
  VKT-koodissa se on KIOSin lähettämä tietue, myös silloin kun se on valmis suoritus arvosanoineen.
- **Tutkinto** tarkoittaa KIOSin VKT-käyttöliittymässä ja Kielitutkintorekisterin VKT-sivuilla
  kielitaitoa (kirjallinen, suullinen tai ymmärtämisen taito), mutta muualla koko kielitutkintoa.
- **Ei suoritusta** on Kielitutkintorekisterin YKI-suorituksella arviointitila ja arvosana 12,
  VKT-osakokeella virkailijan poistomerkintä ja KIOSin VKT-arvosanoissa "ei suoritettu", jota ei
  lähetetä lainkaan.
- **Tarkistusarviointi kesken** näkyy kansalaiselle KIOSissa siihen asti, että virkailija on
  hyväksynyt tarkistusarvioinnin Kielitutkintorekisterissä: tila `TARKISTUSARVIOITU` ei vielä
  ole kansalaiselle valmis.

## Muu dokumentaatio

- [Tekninen dokumentaatio](../technical/) — arkkitehtuuri, koodikonventiot, integraatiot, ylläpito
- [Eräajot](../db-scheduler)
- [Ulkoiset rajapintakuvaukset](https://virkailija.testiopintopolku.fi/kielitutkinnot/api-docs)
