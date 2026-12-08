# VKT-suoritukset

_Päivitetty viimeksi 8.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

| Agenda                            |
| --------------------------------- |
| 1. Mikä VKT on ja kuka tekee mitä |
| 2. Sanasto                        |
| 3. Suorituksen elinkaari          |
| 4. Tekninen yleiskuva             |
| 5. Ansat ja päätökset             |
| 6. Ylläpito                       |
| 7. Kokeile itse                   |
| Kysymykset                        |
| 8. Lisälukemista                  |

## 1. Mikä VKT on ja kuka tekee mitä

Valtionhallinnon kielitutkinto (VKT) on Opetushallituksen kielitutkinto, jolla osoitetaan suomen
tai ruotsin kielen taito. Kielitutkintorekisteri on tutkintosuoritusten **rekisteri**: se ei ota
vastaan ilmoittautumisia eikä järjestä tutkintoja, vaan säilyttää suoritukset, näyttää ne OPH:n
virkailijoille ja välittää ne KOSKI-järjestelmään. Yhdessä asiassa se on enemmän kuin rekisteri:
erinomaisen taitotason arvosanat kirjataan Kielitutkintorekisterissä.

### Tutkinnon rakenne

- **Kieli:** suomi tai ruotsi.
- **Taitotaso:** tutkintoja on kahta lajia, ja ne kulkevat järjestelmien läpi eri tavoin
  (`Koodisto.VktTaitotaso`).

  | Taitotaso          | Arvosanat                 | Kuka arvioi             | Missä arvosanat kirjataan |
  | ------------------ | ------------------------- | ----------------------- | ------------------------- |
  | Erinomainen        | erinomainen, hylätty      | OPH                     | Kielitutkintorekisterissä |
  | Hyvä ja tyydyttävä | hyvä, tyydyttävä, hylätty | tutkinnon vastaanottaja | KIOSissa                  |

- **Osakokeet:** neljä osakoetta, joista jokainen arvioidaan erikseen: kirjoittaminen, tekstin
  ymmärtäminen, puhuminen ja puheen ymmärtäminen. Ilmoittautuminen voi koskea vain osaa niistä.
- **Kielitaidot:** todistukseen tulevat tulokset ovat kolme kielitaitoa, joista kukin koostuu
  kahdesta osakokeesta. Tekstin ymmärtäminen ja puheen ymmärtäminen kuuluvat kumpikin kahteen
  kielitaitoon.

  | Kielitaito         | Osakokeet                                 |
  | ------------------ | ----------------------------------------- |
  | Kirjallinen taito  | kirjoittaminen, tekstin ymmärtäminen      |
  | Suullinen taito    | puhuminen, puheen ymmärtäminen            |
  | Ymmärtämisen taito | tekstin ymmärtäminen, puheen ymmärtäminen |

Hylätyn osakokeen voi uusia myöhemmässä tutkintotilaisuudessa. Yhden henkilön tutkinto kertyy
siksi usein useasta ilmoittautumisesta eri päiviltä.

### Kuka tekee mitä

| Osapuoli                | Rooli                                                                                                                                                  |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Kansalainen             | Ilmoittautuu KIOSissa, osallistuu tutkintoon ja näkee suorituksen Oma Opintopolussa.                                                                   |
| Tutkinnon vastaanottaja | Hyvän ja tyydyttävän taitotason tutkinnon järjestävä ja arvioiva henkilö. Kirjaa arvosanat KIOSiin.                                                    |
| KIOS                    | OPH:n ilmoittautumisjärjestelmä: tutkintotilaisuudet, ilmoittautumiset, ajanvaraukset ja maksut. **Kielitutkintorekisterin ainoa VKT-tietojen lähde.** |
| Kielitutkintorekisteri  | Rekisteri. Vastaanottaa tiedot KIOSista, erinomaisen taitotason arvosanat virkailijalta ja lähettää suoritukset KOSKI-järjestelmään.                   |
| OPH-virkailija          | Kirjaa erinomaisen taitotason arvosanat Kielitutkintorekisterissä, selaa suorituksia ja lataa CSV-raportteja.                                          |
| KOSKI                   | OPH:n opintosuoritusten tietovaranto, josta suoritus näkyy kansalaiselle Oma Opintopolussa.                                                            |
| Oppijanumerorekisteri   | Henkilöiden tunnisteet (oppijanumero). Kielitutkintorekisteri tarkistaa sieltä henkilön jokaisen vastaanoton yhteydessä.                               |

Tietovirtakaavioita on kaksi, yksi kummallekin taitotasolle. Nuoli kertoo tiedon kulkusuunnan ja
nuolen väri sen, lähteekö tieto heti, ajastetusti vai käyttäjän toimesta.

[![VKT erinomainen — tietovirrat](../technical/kaaviot/vkt-erinomainen.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/vkt-erinomainen.svg)

[![VKT hyvä ja tyydyttävä — tietovirrat](../technical/kaaviot/vkt-hyva-ja-tyydyttava.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/vkt-hyva-ja-tyydyttava.svg)

Kolme asiaa, jotka kaavioista kannattaa panna merkille:

- **Molemmat taitotasot tulevat samaa polkua.** KIOS lähettää sekä erinomaisen taitotason
  ilmoittautumiset että hyvän ja tyydyttävän taitotason valmiit suoritukset polkuun
  `PUT /api/vkt/kios`. Ero on sisällössä: ensimmäisissä ei ole arvosanoja, jälkimmäisissä on.
- **Tieto kulkee yhteen suuntaan.** Kielitutkintorekisteri ei kysy KIOSilta mitään eikä lähetä
  sinne mitään takaisin, ei myöskään virkailijan kirjaamia erinomaisen taitotason arvosanoja.
- **Hyvän ja tyydyttävän taitotason suoritusta ei voi muokata Kielitutkintorekisterissä.**
  Arvosanat ovat KIOSin tietoa, ja korjaus tehdään siellä.

Rajapinnat ja ajoitukset on kuvattu tarkemmin sivulla [Integraatiot](../technical/integraatiot.md).

## 2. Sanasto

| Termi                     | Merkitys                                                                                                                                                                        | Koodissa                                                            |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Ilmoittautuminen          | Yksi KIOSin lähettämä kokonaisuus: henkilö, kieli, taitotaso ja osakokeet. Rekisterissä myös valmis hyvän ja tyydyttävän taitotason suoritus on "ilmoittautuminen".             | `VktSuoritusEntity`, taulu `vkt_suoritus`                           |
| Ilmoittautumisen tunniste | Lähdejärjestelmä ja sen antama tunniste, esimerkiksi `KIOS:ET-12345`. Pysyy samana ja yhdistää versiot toisiinsa.                                                               | `ilmoittautumisenId`, `LahdejarjestelmanTunniste`                   |
| Versio                    | Yksi rivi taulussa `vkt_suoritus`. KIOSin lähetys, joka muuttaa jotain, lisää uuden rivin. Ilmoittautumisen nykytila on sen viimeisin versio.                                   | `id`, `createdAt`                                                   |
| Tutkintoryhmä             | Saman henkilön saman kielen ja taitotason kaikki ilmoittautumiset. Tietosivu, arviointi ja KOSKI-siirto käsittelevät aina koko ryhmää.                                          | `CustomVktSuoritusRepository.Tutkintoryhma`                         |
| Osakoe                    | Tutkinnon osa, jolla on tutkintopäivä, arvosana ja arviointipäivä.                                                                                                              | `VktOsakoe`, taulu `vkt_osakoe`                                     |
| Kielitaito                | Kahden osakokeen yhdistelmä, jonka arvosana lasketaan osakokeista. Käyttöliittymässä ja koodissa tätä kutsutaan myös tutkinnoksi.                                               | `VktTutkinto`, `Koodisto.VktKielitaito`                             |
| Arvosana                  | Erinomainen, hyvä, tyydyttävä tai hylätty. Puuttuva arvosana tarkoittaa, ettei osakoetta ole vielä arvioitu.                                                                    | `Koodisto.VktArvosana`                                              |
| Ei suoritusta             | Virkailijan merkintä erinomaisen taitotason osakokeelle, johon henkilö ei osallistunut. Osakoe poistuu rekisteristä säilytysajan jälkeen.                                       | `merkittyPoistettavaksi`                                            |
| Suorituksen vastaanottaja | Tutkinnon vastaanottajan henkilö-OID. Erinomaisella taitotasolla Kielitutkintorekisteri täyttää tähän oman palvelukäyttäjänsä.                                                  | `suorituksenVastaanottaja`                                          |
| Suorituspaikkakunta       | Kuntakoodi. Erinomaisella taitotasolla oletus on Helsinki (`091`).                                                                                                              | `suorituspaikkakunta`                                               |
| Uusintaoikeus             | Oikeus uusia hylätty osakoe, kun saman kielitaidon toinen osakoe on hyväksytty. Voimassa kolme vuotta hylkäyksestä, kuitenkin enintään 31.12.2028 asti.                         | `vkt/uusintaoikeus/`                                                |
| Oppijanumero              | Henkilön pysyvä tunniste Oppijanumerorekisterissä (OID). Kielitutkintorekisteri vaihtaa vastaanotossa linkitetyn oppijanumeron henkilön pääasialliseen (master) oppijanumeroon. | `suorittajanOid`, `OppijanumeroValidation.mapHenkiloOidToMasterOid` |
| Opiskeluoikeus            | KOSKI-järjestelmän tietue, johon tutkintoryhmän suoritus on tallennettu. Kielitutkintorekisteri saa sen OID:n vastauksena siirrosta.                                            | `koskiOpiskeluoikeus`                                               |

Kielitaidon arvosana lasketaan näin (`VktTutkinto.arviointi`):

1. Jokaisesta osakokeesta otetaan paras arvosana, jos osakoe on suoritettu useasti.
2. Kielitaidon arvosana on näistä heikompi.
3. Jos jompikumpi osakoe on arvioimatta, kielitaidolla ei ole arvosanaa.

Uusinta lasketaan samaan kielitaitoon vain, jos se on tehty kolmen vuoden kuluessa ryhmän
ensimmäisestä tutkintopäivästä. Myöhemmät osakokeet muodostavat oman kielitaitonsa
(`VktOsakoePartitioning`).

## 3. Suorituksen elinkaari

VKT-suorituksella ei ole tallennettua tilaa. Tilanne näkyy siitä, onko osakokeilla arvosanat ja
onko tutkintoryhmä siirretty KOSKI-järjestelmään.

### Erinomainen taitotaso

[![VKT erinomainen — suorituksen kulku](../technical/kaaviot/vkt-erinomainen-prosessi.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/vkt-erinomainen-prosessi.svg)

| Tilanne                                               | Mitä tapahtuu                                                                                                                                         |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| KIOS lähettää ilmoittautumisen tutkintopäivän jälkeen | Kielitutkintorekisteri tallentaa osakokeet ilman arvosanoja ja täyttää suorituspaikkakunnaksi Helsingin ja vastaanottajaksi palvelukäyttäjänsä.       |
| Ilmoittautuminen näkyy virkailijalle                  | Valikon kohta "Erinomaisen taidon ilmoittautuneet" listaa ilmoittautumiset, joilta puuttuu arvosanoja.                                                |
| Virkailija kirjaa arvosanat tietosivulla              | Osakokeen arvosana ja arviointipäivä päivittyvät. Tyhjäksi jätetty arviointipäivä on tallennuspäivä. Tutkintoryhmä palaa KOSKI-siirron jonoon.        |
| Virkailija valitsee osakokeelle "Ei suoritusta"       | Osakoe merkitään poistettavaksi. Tuotannossa se poistuu seitsemän päivän kuluttua, ja sitä ennen merkinnän voi perua valitsemalla arvosanan.          |
| Ryhmän jokainen osakoe on arvioitu                    | Yöajo lähettää KOSKI-järjestelmään ne kielitaidot, joiden molemmat osakokeet on suoritettu, ja tallentaa vastauksena saadun opiskeluoikeuden OID:n.   |
| Henkilö ilmoittautuu uusimaan osakokeen               | KIOS lähettää uuden ilmoittautumisen, joka liittyy samaan tutkintoryhmään. Ryhmää ei lähetetä KOSKI-järjestelmään, ennen kuin uusintakin on arvioitu. |
| Virkailija korjaa jo siirrettyä arvosanaa             | Ryhmä palaa jonoon, ja seuraava yöajo päivittää saman opiskeluoikeuden.                                                                               |

### Hyvä ja tyydyttävä taitotaso

[![VKT hyvä ja tyydyttävä — suorituksen kulku](../technical/kaaviot/vkt-hyva-ja-tyydyttava-prosessi.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/vkt-hyva-ja-tyydyttava-prosessi.svg)

| Tilanne                               | Mitä tapahtuu                                                                                                                                               |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| KIOS lähettää valmiin suorituksen     | Kielitutkintorekisteri tallentaa sen arvosanoineen. Lähetys hylätään (HTTP 400), jos jokin osakoe on arvioimatta tai paikkakunta tai vastaanottaja puuttuu. |
| Suoritus näkyy virkailijalle          | Valikon kohta "Hyvän ja tyydyttävän taidon suoritukset". Tietosivulla ei ole lomaketta.                                                                     |
| Seuraava yöajo                        | Suoritus lähetetään KOSKI-järjestelmään samoilla ehdoilla kuin erinomainen taitotaso.                                                                       |
| KIOS lähettää suorituksen muuttuneena | Muutoksesta tallentuu uusi versio, ja ryhmä lähetetään KOSKI-järjestelmään uudelleen.                                                                       |

### Yhteistä molemmille

- **Uusi versio vain muutoksesta.** KIOS lähettää tietoja tunnin välein. Lähetys, joka ei eroa
  ilmoittautumisen viimeisimmästä versiosta, ei tallenna mitään.
- **Virkailijan arvosanat säilyvät.** KIOS ei tunne erinomaisen taitotason arvosanoja, joten sen
  lähetyksessä niitä ei ole. Kielitutkintorekisteri kopioi ne tallennetusta versiosta saapuvaan
  ennen vertailua. Osakoe tunnistetaan samaksi tyypin ja tutkintopäivän perusteella.
- **KOSKI-siirron ehdot.** Tutkintoryhmä lähetetään, kun sen jokainen osakoe on arvioitu,
  suorituspaikkakunta tiedetään ja vähintään yhden kielitaidon molemmat osakokeet on suoritettu.
  Ehdot ovat `KoskiVktRequestMapper`issa, ja tietosivun Integraatiot-osio kertoo, mikä niistä
  jää täyttymättä.
- **Yksi opiskeluoikeus tutkintoryhmää kohden.** Ryhmän kaikki ilmoittautumiset yhdistetään
  yhdeksi KOSKI-opiskeluoikeudeksi, jota myöhemmät siirrot päivittävät.
- **Epäonnistunut siirto yritetään uudelleen.** KOSKI-järjestelmän hylkäämä ryhmä jää jonoon ja
  näkyy sivulla `/vkt/koski-virheet`, kunnes siirto onnistuu.

## 4. Tekninen yleiskuva

VKT:n koodi on paketissa `vkt/`: controllerit, service ja repositoryt päätasolla, sivut
alipaketissa `vkt/html/` ja uusintaoikeusraportti alipaketissa `vkt/uusintaoikeus/`.

Vastaanotettavan JSONin rakenne ja validointi ovat paketissa `tiedontuontischema/`
(`VktSuoritus`, `VktValidation`), ja KOSKI-siirto paketissa `koski/` (`KoskiService`,
`KoskiVktRequestMapper`).

### Taulut ja versiointi

| Taulu          | Sisältö                                                                             |
| -------------- | ----------------------------------------------------------------------------------- |
| `vkt_suoritus` | Ilmoittautumisen versio: henkilö, kieli, taitotaso, paikkakunta, KOSKI-siirron tila |
| `vkt_osakoe`   | Version osakokeet: tyyppi, tutkintopäivä, arvosana, arviointipäivä, poistomerkintä  |
| `vkt_tutkinto` | Version kielitaidot. Arvosanat lasketaan näytettäessä osakokeista, ei lueta tästä.  |

Esimerkki yhden henkilön suomen kielen erinomaisen taitotason riveistä:

| `id` | `ilmoittautumisen_id` | `created_at`   | Sisältö                  |
| ---- | --------------------- | -------------- | ------------------------ |
| 812  | `KIOS:ET-4410`        | 3.9.2026 10:00 | neljä osakoetta          |
| 840  | `KIOS:ET-4410`        | 9.9.2026 14:00 | sama, sukunimi muuttunut |
| 1203 | `KIOS:ET-5120`        | 2.3.2027 09:00 | puhumisen uusinta        |

Tästä seuraa kolme asiaa, jotka toistuvat kaikessa koodissa:

- **Kolmenlaisia tunnisteita.** `id` yksilöi version, `ilmoittautumisen_id` ilmoittautumisen ja
  tutkintoryhmä (oppijanumero, kieli, taitotaso) sen kokonaisuuden, jota virkailija katsoo.
  Tietosivun osoite on ryhmän mukainen: `/vkt/suoritukset/{oppijanumero}/{kieli}/{taso}`.
- **"Suoritus" tarkoittaa ryhmän ilmoittautumisten viimeisimpiä versioita.** Esimerkissä ne ovat
  rivit 840 ja 1203. Lista, laskenta ja CSV rajaavat viimeisimpään versioon samalla `viimeisimmat`-
  alikyselyllä, ja tietosivu hakee ne metodilla `getOppijanSuoritusIds`.
- **Rivin lisää vain KIOSin lähetys.** `CustomVktSuoritusRepository.save` vertaa saapuvaa
  ilmoittautumista viimeisimpään versioon (`equalsIgnoringAnnotated(…, "VKT")`) ja tallentaa vain
  muutoksen. Kielitutkintorekisterin omat kirjoitukset, eli arvosanat ja KOSKI-siirron tila, ovat
  `UPDATE`-lauseita olemassa oleviin riveihin.

Tietokantaa käytetään Spring JDBC:llä ilman JPA:ta. Migraatiot ovat hakemistossa
`server/src/main/resources/db/migration`.

### Rajapinnat ja näkymät

Koneille (`VktApiController`):

| Polku               | Kutsuja | Tarkoitus                                        |
| ------------------- | ------- | ------------------------------------------------ |
| `PUT /api/vkt/kios` | KIOS    | Ilmoittautumisen tai valmiin suorituksen lähetys |

KIOS kirjautuu CAS-palvelutiketillä eikä OAuth2:lla kuten muut Kielitutkintorekisteriin tietoa
lähettävät järjestelmät.

Virkailijalle (`VktViewController`, CAS-kirjautuminen). Sivut renderöidään palvelimella
(`kotlinx.html`), eikä selaimessa ole sovelluskoodia.

| Polku                                            | Sivu                                                                           |
| ------------------------------------------------ | ------------------------------------------------------------------------------ |
| `/vkt/`                                          | Lista: haku, rajaus, järjestys, sivutus                                        |
| `/vkt/erinomainen/ilmoittautuneet`               | Ohjaus listaan rajauksella: erinomainen taitotaso, arviointeja puuttuu         |
| `/vkt/erinomainen/arvioidut`                     | Ohjaus listaan rajauksella: erinomainen taitotaso, arvioitu ainakin osittain   |
| `/vkt/hyvajatyydyttava/suoritukset`              | Ohjaus listaan rajauksella: hyvä ja tyydyttävä taitotaso                       |
| `/vkt/suoritukset/{oppijanumero}/{kieli}/{taso}` | Tutkintoryhmän tietosivu. Erinomaisella taitotasolla siinä on arviointilomake. |
| `/vkt/uusintaoikeudet`                           | Raportti henkilöistä, joilla on oikeus uusia hylätty osakoe                    |
| `/vkt/koski-virheet`                             | Tutkintoryhmät, joiden KOSKI-siirto on epäonnistunut                           |

Listalla ja uusintaoikeusraportilla on CSV-lataus (`GET /api/vkt/suoritus`,
`GET /api/vkt/uusintaoikeudet`). Uusintaoikeuksien CSV:hen haetaan lisäksi henkilöiden yhteystiedot
Oppijanumerorekisteristä, ellei henkilötietoja ole piilotettu. Rajapintojen kuvaus esimerkkeineen
on osoitteessa `/kielitutkinnot/api-docs`.

### Eräajot

Ajastus tehdään db-schedulerilla, ja aikataulut ovat `application*.properties`-tiedostoissa.

| Eräajo                                 | Aikataulu (tuotanto) | Asetus                                 |
| -------------------------------------- | -------------------- | -------------------------------------- |
| Lähetä VKT-suoritukset KOSKI-palveluun | öisin klo 1.00       | `kitu.koski.scheduling.vkt.schedule`   |
| Poista merkityt VKT-suoritukset        | tunnin välein        | `kitu.vkt.scheduling.cleanup.schedule` |

Jälkimmäinen poistaa osakokeet, joiden poistomerkinnän säilytysaika
(`kitu.vkt.scheduling.cleanup.retentionTime`, tuotannossa `7d`) on kulunut, ja sen jälkeen
ilmoittautumiset, joille ei jäänyt yhtään osakoetta.

Eräajojen tila ja historia näkyvät db-schedulerin käyttöliittymässä, josta ajon voi myös
käynnistää käsin ([Eräajot](../db-scheduler)).

### Käyttöoikeudet

| Oikeus          | Kenellä                | Mihin                                                                |
| --------------- | ---------------------- | -------------------------------------------------------------------- |
| `VKT_TALLENNUS` | KIOSin palvelukäyttäjä | `PUT /api/vkt/kios`                                                  |
| `READ`          | OPH-virkailija         | Kaikki sivut ja CSV-lataukset, myös erinomaisen taitotason arviointi |

Oikeudet tulevat Opintopolun käyttöoikeuspalvelusta (Otuva) CAS-kirjautumisessa. Säännöt ovat
`security/WebSecurityConfig.kt`:n funktiossa `configureCommonAuthorizations`, ja kaikki, mitä
siellä ei mainita, vaatii virkailijan `READ`-oikeuden.

## 5. Ansat ja päätökset

Jokaisesta kohdasta kerrotaan, mitä ei saa rikkoa ja miksi.

### Kenttä, jonka Kielitutkintorekisteri kirjoittaa itse

- **Sääntö:** jos lisäät `VktSuoritusEntity`yn tai sen osakokeelle kentän, jota KIOS ei lähetä
  vaan jonka Kielitutkintorekisteri täyttää itse, kopioi se tallennetusta versiosta metodissa
  `kitunTiedotSailyttaen` tai merkitse se `@IgnoreForEquality("VKT")`. Hyvän ja tyydyttävän
  taitotason arvosanoja ei saa ohittaa vertailussa.
- **Miksi:** KIOS lähettää saman ilmoittautumisen uudelleen ilman Kielitutkintorekisterin tietoja.
  Ilman kopiointia lähetys näyttää muutokselta ja luo version, jolta puuttuvat virkailijan
  arvosanat ja opiskeluoikeuden OID. Hyvän ja tyydyttävän taitotason arvosanat taas tulevat
  KIOSilta, joten niiden korjauksen on luotava uusi versio.

### Opiskeluoikeuden OID kuuluu tutkintoryhmälle

- **Sääntö:** KOSKI-järjestelmään lähetettävässä pyynnössä on oltava opiskeluoikeuden OID aina,
  kun ryhmä on jo kerran siirretty. Jos ryhmän viimeisimmillä versioilla ei ole OID:tä, se haetaan
  ryhmän miltä tahansa riviltä (`findKoskiOpiskeluoikeus`). Älä poista tätä hakua.
- **Miksi:** OID on ainoa pysyvä tunniste. Pyynnön `lähdejärjestelmänId` on muotoa
  `vkt.<ryhmän uusimman rivin id>`, joten se vaihtuu jokaisen version myötä. Ilman OID:tä
  KOSKI-järjestelmä ei löydä aiempaa opiskeluoikeutta ja luo henkilölle toisen.

### Siirron kirjaus koskee vain lähetettyjä versioita

- **Sääntö:** `markSuoritusTransferredToKoski` merkitsee käsitellyiksi ryhmän rivit lähetettyjen
  osakokeiden suurimpaan `suoritus_id`:hen asti, ei koko ryhmää. Pidä raja.
- **Miksi:** KIOSin lähetys voi saapua kesken yöajon. Jos kirjaus merkitsisi koko ryhmän, juuri
  saapunut ilmoittautuminen jäisi siirtämättä. Vanhemmat versiot on silti merkittävä, koska jono
  poimii ryhmän minkä tahansa käsittelemättömän rivin perusteella.

### Arvioinnin tallennus tarkistaa itse, mitä saa muuttaa

- **Sääntö:** `VktSuoritusService.tallennaErinomaisenArviointi` tarkistaa, että taitotaso on
  erinomainen ja että lomakkeen jokainen osakoe kuuluu osoitteen tutkintoryhmän viimeisimpiin
  versioihin. Älä poista tarkistuksia äläkä lisää toista polkua, joka päivittää osakokeita
  tunnisteella.
- **Miksi:** arviointi vaatii vain virkailijan `READ`-oikeuden, ja lomake lähettää osakokeiden
  tunnisteet. Ilman tarkistusta lomakkeella voisi muuttaa minkä tahansa osakokeen arvosanaa, myös
  KIOSin toimittamia hyvän ja tyydyttävän taitotason arvosanoja. Tallennus tehdään yhdessä
  transaktiossa ja kirjataan auditlokiin.

### Polku, joka näyttää kuolleelta

- **Sääntö:** älä poista polkua `GET /api/vkt/kios/j_spring_cas_security_check`
  (`VktApiController.casDebugRoute`), vaikka siihen ei viitata mistään.
- **Miksi:** KIOSin CAS-asiakas kirjautuu tämän osoitteen kautta ennen kuin se lähettää tietoja.
  Ilman polkua KIOSin lähetykset lakkaavat.

### Uusintaoikeuden säännöt ovat yhdessä kyselyssä

- **Sääntö:** uusintaoikeusraportin säännöt ovat `VktUusintaoikeusRepository`n SQL-kyselyssä,
  jossa jokainen ehto on kommentoitu ("Ehto 1"…"Ehto 6"). Kun sääntö muuttuu, muuta kysely ja
  kommentti yhdessä. Älä korvaa kyselyä `VktTutkinto`n laskennalla.
- **Miksi:** kysely on OPH:n määrittelyn toteutus, ja kommentit ovat se kohta, josta määrittelyn
  ja toteutuksen vastaavuuden voi tarkistaa. `VktTutkinto`n kolmen vuoden jaksot alkavat ryhmän
  ensimmäisestä tutkintopäivästä, kun taas uusintaoikeus lasketaan hylkäyksestä. Raportti on
  tyhjä 1.1.2029 alkaen, ja se on tarkoitus poistaa silloin.

### CSV-sarakkeet ovat sopimus

- **Sääntö:** älä nimeä uudelleen, poista tai siirrä `CSV_EXPORT`-saraketta. Uusi sarake lisätään
  `VktSuoritusColumn`in tai `VktUusintaoikeusColumn`in loppuun.
- **Miksi:** virkailijoiden taulukkolaskentapohjat ja raportit nojaavat sarakkeiden nimiin ja
  järjestykseen.

### Rajapinnan esimerkit ovat testejä

- **Sääntö:** jokaisen OpenAPI-kuvauksen esimerkkipyynnön on kelvattava rajapinnalle sellaisenaan.
- **Miksi:** KIOSin kehittäjät rakentavat integraationsa esimerkkien varaan. Build lähettää
  jokaisen esimerkin rajapinnalle ja kaatuu, jos vastaus ei ole 200.

## 6. Ylläpito

Yleinen ylläpito (lokit, hälytykset, deploy) on sivulla
[Ylläpito ja havainnointi](../technical/yllapito.md). Tässä on vain VKT-suorituksia koskeva osa.

### Mistä näkee, mitä tapahtuu

| Mitä haluat tietää                          | Mistä                                                                                                                                |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| Onko KIOS lähettänyt tietoja                | Etusivun VKT-kortin rivi "Viimeisin saapunut suoritus"                                                                               |
| Montako ilmoittautumista odottaa arviointia | Etusivun VKT-kortin rivi "Erinomaisen taidon ilmoittautuneet"                                                                        |
| Miksi suoritus ei ole KOSKI-järjestelmässä  | Tietosivun Integraatiot-osio: puuttuvat tiedot, ajastettu siirto tai siirretty opiskeluoikeus. Virheet sivulla `/vkt/koski-virheet`. |
| Mitä KOSKI-järjestelmään lähetettäisiin     | `/vkt/koski-request/{oppijanumero}/{kieli}/{taso}` palauttaa pyynnön JSONina, tai 404, jos ryhmä ei ole valmis siirtoon              |
| Ovatko eräajot ajossa                       | db-schedulerin käyttöliittymä `/db-scheduler`: viimeisin ajo, seuraava ajo, historia ja käynnistys käsin                             |
| Miksi KIOSin lähetys hylättiin              | Vastauksen `errors`-lista kertoo kentän ja syyn. Sama näkyy sovelluksen lokissa (CloudWatch, lokiryhmä `KituService`).               |

### KOSKI-siirron virheet

Sivu `/vkt/koski-virheet` listaa tutkintoryhmät, joiden viimeisin siirto epäonnistui, ja
KOSKI-järjestelmän virheilmoituksen. Sama virhe näkyy ryhmän tietosivulla. Siirtoa yritetään
uudelleen joka yö, joten ohimenevä vika korjaantuu itsestään ja rivi poistuu listalta. Pysyvä
virhe johtuu yleensä suorituksen tiedoista. Virkailija voi piilottaa virheen listalta, jos sille
ei ole tehtävissä mitään.

### Tavallisia tukipyyntöjä

| Pyyntö                                             | Mitä tehdään                                                                                                                                                                                     |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Erinomaisen taitotason arvosana kirjattiin väärin  | Virkailija korjaa sen tietosivun lomakkeella. Seuraava yöajo päivittää KOSKI-järjestelmän.                                                                                                       |
| Suoritus ei näy Oma Opintopolussa                  | Katso tietosivun Integraatiot-osio. Tavallisin syy on arvioimaton osakoe, usein vielä arvioimaton uusinta.                                                                                       |
| Hyvän ja tyydyttävän taitotason arvosana on väärin | Korjaus tehdään KIOSissa. Tarkista, että korjaus myös saapuu: sivun [Integraatiot](../technical/integraatiot.md) mukaan on avoin kysymys, lähettääkö KIOS pelkän arvosanan korjauksen uudelleen. |
| Henkilö ei osallistunut osakokeeseen               | Virkailija valitsee osakokeelle "Ei suoritusta". Ryhmä siirtyy KOSKI-järjestelmään vasta, kun osakoe on poistunut säilytysajan jälkeen.                                                          |

### Suorituksen siirto heti

Yöajoa ei tarvitse odottaa: eräajon "Lähetä VKT-suoritukset KOSKI-palveluun" voi käynnistää
db-schedulerin käyttöliittymästä. Se lähettää kaikki jonossa olevat tutkintoryhmät.

## 7. Kokeile itse

Harjoitus ajetaan paikallisesti ilman AWS-tunnuksia ja ulkoisia palveluita. Siinä näkyy
erinomaisen taitotason koko kulku ilmoittautumisesta arviointiin ja uusintaan, versiointi sekä
hyvän ja tyydyttävän taitotason valmis suoritus.

### Käynnistys

```shell
docker compose up -d db
./scripts/start_offline_dev.sh ./scripts/start_local_server.sh
```

Avaa `http://localhost:8080/kielitutkinnot`. Sovellus näyttää testikirjautumissivun, josta
valitaan käyttäjä; sen jälkeen VKT-sivut löytyvät valikosta kohdasta "Valtionhallinnon
kielitutkinto".

### Testidataa listalle

Rekisteri on aluksi tyhjä. Satunnaisia suorituksia saa avaamalla selaimessa osoitteen, jonka
viimeinen osa on luotavien suoritusten määrä:

```
http://localhost:8080/kielitutkinnot/dev/mockdata/vkt/suoritus/50
```

Osoite palauttaa luodut suoritukset JSONina, ja ne näkyvät heti listalla. Data kirjoitetaan
suoraan tietokantaan ohi rajapinnan, joten se sopii listan, haun, rajausten ja
uusintaoikeusraportin kokeiluun mutta ei kerro, mitä rajapinta hyväksyy. Polku on käytössä vain
paikallisessa kehityksessä.

### Lähetä ilmoittautuminen

```shell
B=http://localhost:8080/kielitutkinnot

# KIOSin roolissa toimiva testitoken. Se on voimassa minuutin, joten hae uusi tarvittaessa.
# Oikea KIOS kirjautuu CAS-tiketillä, mutta paikallisesti token riittää.
TOKEN=$(curl -s -X POST $B/dev/oauth/token \
  -d grant_type=client_credentials -d client_id=KIOS -d client_secret=x | jq -r .access_token)

# Erinomaisen taitotason ilmoittautuminen neljään osakokeeseen. Jokainen haku arpoo
# uuden tunnisteen, joten tallenna se tiedostoon.
curl -s $B/schema-examples/vkt-erinomainen-ilmoittautuminen.json > ilmoittautuminen.json

laheta() {
  curl -s -w ' [%{http_code}]\n' -X PUT $B/api/vkt/kios \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' --data-binary @"$1"
}

versiot() {
  docker compose exec -T db psql -U kitu -d kitu-dev -c "
    SELECT id, ilmoittautumisen_id, sukunimi, created_at::time(0)
    FROM vkt_suoritus WHERE suorittajan_oid = '1.2.246.562.24.67409348034' ORDER BY id"
}

laheta ilmoittautuminen.json   # {"result":"OK"} [200]
```

Eino Testi Välimaa-Testi näkyy nyt valikon kohdassa "Erinomaisen taidon ilmoittautuneet". Avaa
rivin "Näytä"-linkki: Integraatiot-osio kertoo, ettei suoritus ole valmis siirrettäväksi, ja
luettelee syyt.

### Sama lähetys uudelleen

```shell
laheta ilmoittautuminen.json   # {"result":"OK"} [200]
versiot                        # yksi rivi
```

Vastaus on sama, mutta uutta versiota ei synny.

### Kirjaa arvosanat

Tietosivun Osakokeet-taulukko on lomake. Valitse kirjoittamiselle, tekstin ymmärtämiselle ja
puheen ymmärtämiselle "Erinomainen" ja puhumiselle "Hylätty", jätä arviointipäivät tyhjiksi ja
tallenna.

- Tutkinnot-taulukossa kirjallinen ja ymmärtämisen taito ovat erinomaisia ja suullinen taito
  hylätty, koska kielitaidon arvosana on osakokeista heikompi.
- Integraatiot-osiossa lukee, että siirto KOSKI-järjestelmään on ajastettu. Pyynnön näkee
  osoitteesta `…/vkt/koski-request/1.2.246.562.24.67409348034/FIN/Erinomainen`.
- Sivulla "Uusintaan oikeutetut" on rivi: puhuminen on hylätty ja saman kielitaidon toinen osakoe
  hyväksytty.

### KIOS lähettää ilmoittautumisen uudelleen

```shell
laheta ilmoittautuminen.json   # {"result":"OK"} [200]
versiot                        # yhä yksi rivi
```

Lähetyksessä ei ole arvosanoja, mutta rekisterin arvosanat säilyvät eikä versiota synny.

### Muutos

```shell
jq '.henkilo.sukunimi = "Virtanen-Testi"' ilmoittautuminen.json > muutos.json

laheta muutos.json   # {"result":"OK"} [200]
versiot              # kaksi riviä samalla ilmoittautumisen tunnisteella
```

Tietosivulla on uusi nimi ja samat arvosanat: ne kopioitiin edellisestä versiosta uuteen.

### Uusinta

```shell
jq '.suoritus.lahdejarjestelmanId.id = "900000001"
    | .suoritus.osakokeet |= map(select(.tyyppi == "puhuminen") | .tutkintopaiva = "2027-03-01")' \
  muutos.json > uusinta.json

laheta uusinta.json   # {"result":"OK"} [200]
versiot               # kolme riviä, kaksi ilmoittautumista
```

Uusi ilmoittautuminen liittyy samaan tutkintoryhmään, joten sama tietosivu näyttää nyt viisi
osakoetta. Suullisen taidon arviointi puuttuu, eikä ryhmä ole enää valmis siirrettäväksi. Kirjaa
uusinnalle "Erinomainen": suullinen taito muuttuu erinomaiseksi, koska osakokeesta lasketaan
paras arvosana, ja rivi poistuu uusintaan oikeutettujen listalta.

### Hyvän ja tyydyttävän taitotason suoritus

```shell
curl -s $B/schema-examples/vkt-hyvajatyydyttava-suoritus.json > suoritus.json

laheta suoritus.json   # {"result":"OK"} [200]

jq 'del(.suoritus.osakokeet[0].arviointi)' suoritus.json > virheellinen.json

laheta virheellinen.json   # {"statusCode":"400 BAD_REQUEST","errors":[…],"result":"Failed"} [400]
```

Sama henkilö on nyt myös kohdassa "Hyvän ja tyydyttävän taidon suoritukset". Tietosivulla ei ole
lomaketta, ja suoritus on heti valmis siirrettäväksi. Jälkimmäinen lähetys hylätään, koska
tällä taitotasolla jokaisen osakokeen on oltava arvioitu.

### Kokeiltavaa itse

- Valitse erinomaisen taitotason osakokeelle "Ei suoritusta" ja katso, mitä Integraatiot-osio
  sanoo ja mihin aikaan osakoe poistuu. Paikallisesti säilytysaika on viisi minuuttia, ja
  poiston tekee eräajo "Poista merkityt VKT-suoritukset", jonka voi käynnistää sivulta
  `/db-scheduler`.
- Vaihda sivulla "Uusintaan oikeutetut" tarkastelupäivää rajauksista ja katso, miten lista
  muuttuu.
- Aseta katkaisukohta metodiin `CustomVktSuoritusRepository.save` ja seuraa vertailua
  muuttumattomassa ja muuttuneessa lähetyksessä.

Offline-ajossa KOSKI-siirto on pois päältä, joten sen näkee vain testeistä (`KoskiServiceTest`,
`VktKoskiKirjanpitoTest`).

## 8. Lisälukemista

Dokumentaatio:

- [Integraatiot](../technical/integraatiot.md): KIOS, KOSKI ja Oppijanumerorekisteri
  rajapintoineen
- [Rekisteristä lähtevät tiedot](../technical/lahtevat-tiedot.md#koski-vkt): mitä VKT-suorituksesta
  lähetetään KOSKI-järjestelmään
- [Koodikonventiot](../technical/koodikonventiot.md): `Either`, validoinnin kolme vaihetta
- [Eräajot](../db-scheduler)
- [Ulkoiset rajapintakuvaukset](https://virkailija.testiopintopolku.fi/kielitutkinnot/api-docs):
  KIOSille julkaistu kuvaus rajapinnasta `PUT /api/vkt/kios`
- `CLAUDE.md`: tiivis muistio toteutuksen yksityiskohdista ja niiden syistä

Testit, joista näkee toiminnan esimerkkeinä (`server/src/test/kotlin/fi/oph/kitu/`):

| Aihe                         | Testi                                                                                      |
| ---------------------------- | ------------------------------------------------------------------------------------------ |
| Rajapinta ja validointi      | `vkt/VktTiedonsiirtoTest`, `vkt/VktAuthorizationTest`, `vkt/VktCasAuthorizationTest`       |
| Tallennus ja versiointi      | `vkt/VktVersiointiTest`, `vkt/VktSuoritusRepositoryTest`                                   |
| Tutkintoryhmä ja kielitaidot | `vkt/VktSuoritusServiceTest`, `vkt/VktSuoritusMergeTest`, `vkt/VktPuuttuvatArvioinnitTest` |
| Erinomaisen arviointi        | `vkt/VktErinomaisenArviointiTest`                                                          |
| Haku ja rajaukset            | `vkt/VktSuoritusFilterTest`                                                                |
| KOSKI-siirto                 | `vkt/VktKoskiKirjanpitoTest`, `koski/KoskiServiceTest`, `koski/KoskiRequestMapperTest`     |
| Uusintaoikeus                | `vkt/uusintaoikeus/VktUusintaoikeusRepositoryTest`                                         |
| Käyttöliittymä päästä päähän | `e2e/tests/vkt/vkt-suoritukset.spec.ts`, `e2e/tests/vkt/vkt-uusintaoikeudet.spec.ts`       |
