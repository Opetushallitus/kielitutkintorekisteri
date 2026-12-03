# YKI-arvioijarekisteri

_Päivitetty viimeksi 3.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

| Agenda                                          |
| ----------------------------------------------- |
| 1. Mikä arvioijarekisteri on ja kuka tekee mitä |
| 2. Sanasto                                      |
| 3. Arvioijan elinkaari                          |
| 4. Tekninen yleiskuva                           |
| 5. Ansat ja päätökset                           |
| 6. Ylläpito                                     |
| 7. Kokeile itse                                 |
| Kysymykset                                      |
| 8. Lisälukemista                                |

Arvioijarekisteri on vielä kehitystyön alla. Sivu kuvaa nykyisen toteutuksen, ja yksityiskohdat
voivat muuttua. Osion 1 kohta "Käyttöönoton vaihe" kertoo, mikä osa on käytössä missäkin
ympäristössä.

## 1. Mikä arvioijarekisteri on ja kuka tekee mitä

YKI-arvioijarekisteri on luettelo henkilöistä, joilla on oikeus arvioida yleisten kielitutkintojen
suorituksia. Oikeus on kieli- ja tasokohtainen, ja se myönnetään hallintopäätöksellä viiden vuoden
**arviointikaudeksi**. Kielitutkintorekisteri säilyttää arvioijat, heidän kautensa ja
yhteystietonsa, näyttää ne OPH:n virkailijalle ja välittää ne Solkiin, jossa arviointityö tehdään.

YKI-suorituksista arvioijarekisteri eroaa siinä, että tietoa myös **ylläpidetään**
Kielitutkintorekisterissä. Uusi arvioija tulee rekisteriin hakemuksesta, jonka virkailija
tarkistaa ja vahvistaa, ja sen jälkeen virkailija ylläpitää kausia ja passivoi ne. Arvioijan voi
lisätä myös käsin, mutta se on tarkoitettu vain tietojen korjaamiseen, esimerkiksi kun hakemusten
haku Hakemuspalvelusta ei toimi.

### Kuka tekee mitä

| Osapuoli               | Rooli                                                                                                                        |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| Hakija, arvioija       | Hakee arviointioikeutta tai sen jatkoa Hakemuspalvelun lomakkeella. Arvioi suorituksia Solkissa.                             |
| OPH-virkailija         | Käsittelee hakemuksen Hakemuspalvelussa, tarkistaa ja vahvistaa sen Kielitutkintorekisterissä ja ylläpitää kausia.           |
| Hakemuspalvelu         | OPH:n hakemusjärjestelmä (koodissa `ataru`), jossa arvioijahakemuslomake on. Kielitutkintorekisteri hakee hakemukset sieltä. |
| Solki                  | Jyväskylän yliopiston järjestelmä, jossa arvioijat arvioivat. Saa arvioijat ja kaudet Kielitutkintorekisteristä.             |
| Kielitutkintorekisteri | Rekisteri: arvioijat, arviointikaudet ja arviointioikeudet.                                                                  |
| Oppijanumerorekisteri  | Henkilön nimet ja oppijanumero. Sieltä haetaan myös syntymäaika Solkiin lähetettäväksi ja tieto siitä, onko henkilö kuollut. |

[![YKI-arvioijarekisteri — tietovirrat](../technical/kaaviot/yki-arvioijat.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/yki-arvioijat.svg)

Hakemuksen kulku toimijalta toiselle on kuvattu kahdessa prosessikaaviossa sivulla
[Integraatiot](../technical/integraatiot.md#yki--uuden-arvioijan-hakuprosessi): uuden arvioijan
hakuprosessi ja jatkohakemus. Ne kuvaavat tavoitetilan.

Kolme asiaa, jotka kannattaa panna merkille:

- **Tieto kulkee Solkiin päin.** Suorituksissa Solki lähettää ja Kielitutkintorekisteri
  vastaanottaa. Arvioijarekisterissä Kielitutkintorekisteri on tavoitetilassa tiedon omistaja, ja
  Solki saa siltä jokaisen muutoksen.
- **Mikään ei synny itsestään.** Hakemus ei luo arvioijaa, vaan virkailija tarkistaa ja vahvistaa
  sen. Kuolleeksi merkitystä arvioijasta lähtee ilmoitus, mutta kaudet passivoi virkailija.
- **Käyttöönotto on kesken.** Kaksi kytkintä ratkaisee, saako virkailija muokata ja lähteekö tieto
  Solkiin automaattisesti. Ne avataan ympäristö kerrallaan.

### Käyttöönoton vaihe

| Ympäristö | Virkailija voi muokata | Automaattinen lähetys Solkiin | Hakemusten haku Hakemuspalvelusta |
| --------- | ---------------------- | ----------------------------- | --------------------------------- |
| untuva    | kyllä                  | ei                            | ei                                |
| QA        | kyllä                  | ei                            | kyllä                             |
| tuotanto  | ei                     | ei                            | ei                                |

Kun muokkaus ei ole käytössä, arvioijat näkyvät listalla ja CSV-latauksessa, mutta lisäys- ja
muokkaustoimintoja ei ole. Kun automaattinen lähetys ei ole käytössä, rajapinta ottaa Solkilta
vastaan arvioijan kaikki tiedot ja tallentaa ne sellaisinaan.

## 2. Sanasto

| Termi                 | Merkitys                                                                                                                   | Koodissa                                                                         |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| Arvioija              | Henkilö rekisterissä: oppijanumero, nimet ja yhteystiedot.                                                                 | `YkiArvioijaEntity`, taulu `yki_arvioija`                                        |
| Arviointioikeus       | Oikeus arvioida yhtä kieltä yhdellä tai useammalla tasolla.                                                                | `Kausioikeus`, taulu `yki_arvioija_arviointikausi_oikeus`                        |
| Arviointikausi        | Viiden vuoden jakso, jolle arviointioikeudet on myönnetty. Kaudella on alku- ja päättymispäivä ja yksi tai useampi kieli.  | `YkiArviointikausiEntity`, taulu `yki_arvioija_arviointikausi`, `Arviointikausi` |
| Jatkokausi            | Kausi, joka alkaa arvioijan ensimmäisen rekisteröintipäivän jälkeen.                                                       | `jatkorekisterointi`                                                             |
| ASHA-numero           | Hallintopäätöksen numero, jonka virkailija kirjaa kaudelle.                                                                | `asha_numero`                                                                    |
| Kausimaster           | Kausitaulut, joihin virkailijan muutokset kirjataan. Rekisterin varsinainen tieto.                                         | `YkiArvioijaKausiRepository`                                                     |
| Projektio             | Kausista johdettu taulu, jossa on yksi rivi arvioijan kieltä kohden. Lista, haku ja CSV lukevat sitä.                      | `Kausiprojektio`, taulu `yki_arviointioikeus`                                    |
| Tila                  | Aktiivinen, Passivoitu tai Alkaa myöhemmin. Lasketaan kauden päivistä.                                                     | `Rekisterointitila`                                                              |
| Passivointi           | Kauden päättäminen kesken: päättymispäiväksi tulee passivointipäivä.                                                       | `passivoiKausi`, `passivoiArvioija`                                              |
| Muutosloki            | Tietosivun "Muutoshistoria": kausiin tehdyt toimenpiteet, tekijä ja aika.                                                  | taulu `yki_arvioija_kausi`                                                       |
| Lähetysjono           | Arvioijat, joiden viimeisin muutos ei ole vielä Solkissa.                                                                  | `yki_arvioija.solkiin_lahetetty`, `muokattu`                                     |
| Solki-tunnus          | Solkin arvioijalle antama tunnus, jonka Solki palauttaa lähetyksen vastauksessa.                                           | `yki_arvioija.solki_tunnus`                                                      |
| Säilytysaika          | Viisi vuotta siitä, kun arvioijan viimeinen kausi päättyi tai arvioija passivoitiin. Sen jälkeen merkintä voidaan poistaa. | `Sailytysaika`                                                                   |
| Tarkistettava         | Hakemuspalvelusta haettu hakemus, joka odottaa virkailijan tarkistusta.                                                    | taulu `yki_arvioijahakemus_tarkistettava`                                        |
| Hakemusten kirjanpito | Tieto siitä, mitkä hakemukset on jo käsitelty, jottei niitä haeta uudelleen.                                               | `ArvioijahakemuksenTila`, taulu `yki_arvioijahakemus`                            |
| Lomakkeen kartoitus   | Asetus, joka kertoo, mikä hakemuslomakkeen kysymys ja vastausvaihtoehto vastaa mitäkin kieltä ja tasoa.                    | `ArvioijahakemusLomake`, `arvioijahakemuslomake.yml`                             |
| Muokkauskytkin        | Asetus, joka avaa virkailijan lisäys- ja muokkaustoiminnot.                                                                | `kitu.yki.arvioijarekisteri.muokkaus.enabled`                                    |
| Integraatiokytkin     | Asetus, joka avaa automaattisen lähetyksen Solkiin ja kaventaa Solkilta vastaanotettavan tiedon yhteystietoihin.           | `kitu.yki.arvioijarekisteri.integraatio.enabled`, `ArvioijarekisteriAsetukset`   |

## 3. Arvioijan elinkaari

### Miten arvioija tulee rekisteriin

Tavallinen reitti on hakemus.

| Reitti         | Mitä tapahtuu                                                                                                                                                |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Hakemus        | Kielitutkintorekisteri hakee hakemuksen Hakemuspalvelusta tarkistettavaksi. Virkailija tarkistaa tiedot ja vahvistaa, jolloin arvioija ja kausi tallentuvat. |
| Lisäys käsin   | Vain tietojen korjaamiseen. Virkailija hakee henkilön oppijanumerolla, täydentää yhteystiedot, kauden alkupäivän ja arviointioikeudet ja tallentaa.          |
| Solkin lähetys | Kun integraatiokytkin on pois, Solki lähettää arvioijan tiedot rajapintaan ja ne tallennetaan sellaisinaan.                                                  |

Henkilön nimet tulevat oppijanumerorekisteristä, ja lomake esitäyttää sieltä myös yhteystiedot.
Henkilöllä on oltava oppijanumero: yksilöimätöntä henkilöä ei voi lisätä.

### Hakemuksen käsittely

Hakemukset haetaan öisin ja hakemussivun painikkeesta. Haku pyytää Hakemuspalvelulta ne
arvioijahakemuslomakkeen hakemukset, jotka virkailija on siellä merkinnyt käsitellyiksi ja
hakukelpoisiksi.

| Tilanne                                                     | Mitä tapahtuu                                                                                                 |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| Hakemus on kunnossa                                         | Hakemus tulee listalle tarkistettavaksi: nimi, haetut kielet ja tasot sekä päätösmaksun tila.                 |
| Hakijaa ei ole yksilöity oppijanumerorekisterissä           | Hakemus odottaa. Se haetaan joka haulla uudelleen ja tulee tarkistettavaksi, kun henkilö on yksilöity.        |
| Lomakkeen kartoitus ei tunne vastausta tai vastaus on rikki | Hakemus kirjataan virheeksi ja näkyy virhesivulla. Se haetaan joka haulla uudelleen.                          |
| Virkailija vahvistaa hakemuksen                             | Arvioija ja kausi tallentuvat. Olemassa olevalle arvioijalle lisätään uusi kausi ja yhteystiedot päivittyvät. |
| Hakemus ei enää ole Hakemuspalvelun listauksessa            | Tarkistettava, virhe tai odottava hakemus poistuu.                                                            |

Tarkistuslomake on sama kuin käsin lisäyksessä, ja se esitäytetään hakemuksen kielillä, tasoilla
ja yhteystiedoilla. Kauden alkupäiväksi ehdotetaan tätä päivää tai, jos hakijalla on hakemuksen
kielellä jo kausi, sen päättymistä seuraavaa päivää. Virkailija korjaa päivän hallintopäätöksen
mukaiseksi ja kirjaa ASHA-numeron, joka on tässä pakollinen. Hakemusta ei hylätä
Kielitutkintorekisterissä: jos sen tila muutetaan Hakemuspalvelussa, se poistuu seuraavalla haulla.

Päätösmaksun tila näytetään listalla ja lomakkeella, ja lomake varoittaa, jos maksua ei ole
kirjattu. Vahvistusta se ei estä.

### Kaudet

| Tilanne                           | Mitä tapahtuu                                                                                                  |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| Virkailija lisää kauden           | Päättymispäivä lasketaan: viisi vuotta alkupäivästä, viimeinen päivä mukaan lukien.                            |
| Virkailija muokkaa kautta         | Alkupäivä, kielet, tasot ja ASHA-numero päivittyvät. Kausi säilyttää tunnisteensa.                             |
| Virkailija passivoi kauden        | Kausi päättyy passivointipäivään. Tila on "Aktiivinen" vielä sen päivän loppuun.                               |
| Virkailija passivoi arvioijan     | Arvioijan kaikki kaudet päättyvät tähän päivään.                                                               |
| Virkailija poistaa kauden         | Kausi ja sen arviointioikeudet poistuvat. Tarkoitettu väärälle henkilölle kirjatun kauden korjaamiseen.        |
| Kauden päättymispäivä on ohitettu | Tila on "Passivoitu". Mitään ei tarvitse tehdä.                                                                |
| Tulevan kauden alkupäivä koittaa  | Tila vaihtuu arvosta "Alkaa myöhemmin" arvoon "Aktiivinen". Yöllinen eräajo päivittää listan käyttämän taulun. |

Kausien säännöt:

- Arvioijalla voi olla samaan aikaan useampi kausi, kunhan niillä ei ole yhteistä kieltä.
- Samalla kielellä kaudet eivät saa olla päällekkäin.
- Kahdella kaudella ei voi olla samoja päiviä. Uusi kieli samoille päiville lisätään olemassa
  olevaan kauteen.
- Alkupäivä voi olla enintään vuoden päässä tulevaisuudessa.

### Lähetys Solkiin

Jokainen Kielitutkintorekisterissä tehty tallennus vie arvioijan lähetysjonoon. Kun
integraatiokytkin on päällä:

1. Tallennuksen jälkeen tehdään heti yksi lähetysyritys, ja virkailija näkee tuloksen tietosivulla.
2. Epäonnistunutta lähetystä yritetään uudelleen 15 minuutin välein, enintään kolme kertaa.
3. Sen jälkeen lähetystä yritetään kerran yössä, kunnes se onnistuu.

Sanomassa ovat joka kerta arvioijan yhteystiedot ja kaikki kaudet, myös päättyneet. Solki
palauttaa arvioijan Solki-tunnuksen, joka tallennetaan.

Kun kytkin on pois, arvioija jää jonoon. Tietosivun painike "Lähetä uudelleen Solkiin" lähettää
yhden arvioijan silloinkin.

### Arvioija poistuu rekisteristä

| Tilanne                                                                 | Mitä tapahtuu                                                                                        |
| ----------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Arvioijan kaudet ovat päättyneet tai arvioija on passivoitu             | Merkintä säilyy viisi vuotta.                                                                        |
| Säilytysaika on täyttynyt ja poistoajo käynnistetään                    | Arvioija poistetaan, ja Solkille lähetetään poistoilmoitus.                                          |
| Arvioija on merkitty kuolleeksi tai passivoitu oppijanumerorekisterissä | Viikoittainen eräajo lähettää ilmoituksen Slackiin ja sähköpostiin. Virkailija passivoi kaudet itse. |

## 4. Tekninen yleiskuva

Koodi on näissä paketeissa:

- `yki/arvioijat/` — arvioijat, kaudet, lista, lomakkeet ja eräajot
- `yki/arvioijat/hakemus/` — hakemusten haku, tarkistus, virheet ja kirjanpito
- `yki/arvioijat/solki/` — lähetys Solkiin
- `ataru/` — Hakemuspalvelun asiakas
- `ilmoitukset/` — ilmoitukset Slackiin ja sähköpostiin

### Taulut

| Taulu                                | Sisältö                                                                                     |
| ------------------------------------ | ------------------------------------------------------------------------------------------- |
| `yki_arvioija`                       | Arvioija: oppijanumero, nimet, yhteystiedot, passivointihetki ja Solki-lähetyksen tila      |
| `yki_arvioija_arviointikausi`        | Kausi: alku- ja päättymispäivä ja ASHA-numero                                               |
| `yki_arvioija_arviointikausi_oikeus` | Kauden arviointioikeudet: kieli ja tasot                                                    |
| `yki_arviointioikeus`                | Projektio: yksi rivi arvioijan kieltä kohden siitä kaudesta, joka kielellä on ajankohtaisin |
| `yki_arvioija_kausi`                 | Muutosloki                                                                                  |
| `yki_arvioija_poisto`                | Solkille lähtevät poistoilmoitukset, kunnes ne on toimitettu                                |
| `yki_arvioijahakemus_tarkistettava`  | Tarkistusta odottavat hakemukset                                                            |
| `yki_arvioijahakemus_virhe`          | Hakemukset, joita ei voitu ottaa tarkistettaviksi, ja virheen syy                           |
| `yki_arvioijahakemus`                | Kirjanpito: yksilöintiä odottavat, vahvistettavana olevat ja vahvistetut hakemukset         |

Projektioon valitaan jokaiselle kielelle yksi kausi: voimassa oleva, muuten tuleva, muuten
viimeksi päättynyt (`Kausiprojektio`). Projektio kirjoitetaan uudelleen jokaisen kausimuutoksen
yhteydessä.

Henkilötunnusta ei tallenneta hakemuksista eikä käsin lisätyistä arvioijista.

### Rajapinnat

| Suunta | Kutsu                                          | Tarkoitus                                                                                              |
| ------ | ---------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| sisään | `POST /yki/api/arvioija` (OAuth2)              | Solki lähettää arvioijan. Integraatiokytkin päällä siitä päivitetään vain yhteystiedot.                |
| ulos   | `POST {kitu.yki.baseUrl}arvioija` (Basic)      | Arvioija ja kaudet Solkiin (`SolkiArvioijaRequest`) sekä poistoilmoitus (`SolkiArvioijaPoistoRequest`) |
| ulos   | Hakemuspalvelu, `…/lomake-editori/api/…` (CAS) | Hakemusten listaus, hakemusten sisältö ja päätösmaksun tila                                            |
| ulos   | Oppijanumerorekisteri                          | Henkilön tiedot lomakkeelle, syntymäaika Solki-sanomaan ja viikoittainen tarkistus                     |
| sisään | `GET /yki/api/arvioijat` (virkailijan istunto) | Listan CSV-lataus                                                                                      |

Solkiin lähtevät kentät on lueteltu sivulla
[Rekisteristä lähtevät tiedot](../technical/lahtevat-tiedot.md#solki-arvioija).

### Näkymät

| Reitti                                     | Sivu                                                                                |
| ------------------------------------------ | ----------------------------------------------------------------------------------- |
| `/yki/arvioijat`                           | Lista: yksi rivi arvioijan kieltä kohden, haku, rajaus ja CSV                       |
| `/yki/arvioijat/{id}`                      | Tietosivu: henkilötiedot, kaudet, muutoshistoria ja Integraatiot-kortti             |
| `/yki/arvioijat/uusi`                      | Lisäys: haku oppijanumerolla ja lomake                                              |
| `/yki/arvioijat/{id}/muokkaa`              | Yhteystietojen muokkaus                                                             |
| `/yki/arvioijat/{id}/kaudet/…`             | Kauden lisäys, muokkaus, passivointi ja poisto                                      |
| `/yki/arvioijat/hakemukset`                | Tarkistettavat hakemukset, muut käsittelemättömät ja painike "Hae uudet hakemukset" |
| `/yki/arvioijat/hakemukset/{oid}/tarkista` | Hakemuksen tarkistus ja vahvistus                                                   |
| `/yki/arvioijat/hakemukset/virheet`        | Virheelliset hakemukset                                                             |

Etusivun YKI-kortissa on arvioijien määrä sekä rivit "Arvioijien Solki-lähetyksen virheet",
"Tarkistettavat arvioijahakemukset" ja "Virheelliset arvioijahakemukset".

### Eräajot

| Eräajo                                                | Aikataulu             | Tehtävä                                                                                      |
| ----------------------------------------------------- | --------------------- | -------------------------------------------------------------------------------------------- |
| Hae YKI-arvioijahakemukset atarusta                   | öisin klo 4.00        | Hakee hakemukset tarkistettaviksi. On olemassa vain, kun Hakemuspalvelun osoite on asetettu. |
| Laheta YKI-arvioijat Solkiin                          | 15 minuutin välein    | Lähettää jonon. On olemassa vain, kun integraatiokytkin on päällä.                           |
| Laheta epaonnistuneet YKI-arvioijat Solkiin           | öisin klo 2.15        | Yrittää kaikkia lähettämättömiä. On olemassa vain, kun integraatiokytkin on päällä.          |
| Paivita YKI-arvioijien arviointioikeusprojektio       | öisin klo 3.15        | Päivittää projektion kausista. Ei tee mitään, kun integraatiokytkin on pois.                 |
| Tarkista YKI-arvioijien tila oppijanumerorekisterista | maanantaisin klo 7.00 | Ilmoittaa arvioijista, jotka on merkitty kuolleiksi tai passivoitu.                          |
| Poista sailytysajan ylittaneet YKI-arvioijamerkinnat  | vain käsin            | Poistaa arvioijat, joiden säilytysaika on täyttynyt.                                         |
| Synkronoi YKI-arvioijien kaudet arviointioikeuksista  | vain käsin            | Rakentaa kaudet projektiosta. Ajetaan ennen integraatiokytkimen avaamista.                   |

Käsin ajettavilla eräajoilla on aikatauluna karkausvuoden 29.2., jotta ne näkyvät eräajojen
hallinnassa ja ne voi käynnistää sieltä.

### Käyttöoikeudet ja salaisuudet

| Toiminto                                  | Vaatimus                                                               |
| ----------------------------------------- | ---------------------------------------------------------------------- |
| Lista, tietosivu ja CSV                   | virkailijan `READ`-oikeus                                              |
| Lisäys, muokkaus, kaudet ja käsin lähetys | arvioijarekisterin oikeus ja muokkauskytkin päällä                     |
| Hakemussivut                              | arvioijarekisterin oikeus; haku ja tarkistus vaativat muokkauskytkimen |
| `POST /yki/api/arvioija`                  | OAuth2-oikeus `YKI_TALLENNUS`                                          |

Arvioijarekisterin oikeus (`Authority.YKI_ARVIOIJAREKISTERI`) osoittaa toistaiseksi samaan
käyttöoikeuteen kuin `YKI_TALLENNUS`, koska oma käyttöoikeus on vasta tilattu.

Solki-lähetys käyttää samoja tunnuksia kuin YKI-suoritusten rajapinta (`yki-api-user`,
`yki-api-password`). Hakemuspalveluun kirjaudutaan palvelukäyttäjällä (`palvelukayttaja-password`),
jolla on oltava lukuoikeus lomakkeen omistavaan organisaatioon.

## 5. Ansat ja päätökset

Jokaisesta kohdasta kerrotaan, mitä ei saa rikkoa ja miksi.

### Kausi on tieto, projektio on johdettu

- **Sääntö:** kirjoita kausimuutokset kausitauluihin ja anna projektion päivittyä niistä. Älä
  kirjoita tauluun `yki_arviointioikeus` suoraan äläkä tee päätöksiä pelkän projektion perusteella.
- **Miksi:** projektiossa on yksi rivi kieltä kohden, ja valinta riippuu kuluvasta päivästä.
  Siksi se voi olla hetken jäljessä, eikä siinä näy arvioijan muita kausia. Säilytysajan poisto
  lukee tästä syystä molempia ja tarkistaa erikseen, ettei arvioijalla ole voimassa olevaa kautta.

### Tila lasketaan päivistä

- **Sääntö:** älä tallenna tilaa. Jos muutat tilan sääntöä, muuta se molemmissa paikoissa:
  `Rekisterointitila.laske` ja `Rekisterointitila.SQL`. Anna päivä kyselylle parametrina.
- **Miksi:** tallennettu tila vanhenisi itsestään, kun kausi päättyy tai alkaa. Sääntö on
  kirjoitettu kahdesti, koska lista rajaa ja järjestää tilan mukaan tietokannassa.
  `YkiArvioijaTilaSqlTest` pitää ne yhtenevinä. Tietokannan oma päivä ei noudata sovelluksen
  aikavyöhykettä eikä testien kiinnitettyä kelloa.

### Kauden ja arviointioikeuden tunniste on Solkin avain

- **Sääntö:** kauden arviointioikeudet päivitetään paikallaan: vain pois jääneet kielet poistetaan.
  Älä korvaa tätä "poista kaikki ja lisää uudelleen" -kirjoituksella.
- **Miksi:** Solki päivittää omat rivinsä sanoman `id`-kenttien perusteella. Uudelleen lisätty
  rivi saisi uuden tunnisteen joka tallennuksella.

### Solkiin lähtevät aina kaikki kaudet

- **Sääntö:** jokainen kausimuutos palauttaa arvioijan lähetysjonoon, myös päättyneen kauden
  korjaus. Älä lähetä osittaista kausilistaa.
- **Miksi:** lista on täydellinen: siitä puuttuva kausi tarkoittaa Solkille, että kausi on
  poistettu.

### Integraatiokytkin ei koske käsin lähetystä

- **Sääntö:** `SolkiArvioijaClientImpl` ja `SolkiArvioijaServiceImpl` ovat aina olemassa. Älä tee
  niistä ehdollisia.
- **Miksi:** tietosivun painikkeella lähetetään yksi arvioija silloinkin, kun automaattinen lähetys
  on pois. Näin yhteys Solkiin kokeillaan ennen kytkimen avaamista.

### Kaudet rakennetaan ennen integraatiokytkimen avaamista

- **Sääntö:** aja "Synkronoi YKI-arvioijien kaudet arviointioikeuksista" ennen kuin avaat
  integraatiokytkimen ympäristössä.
- **Miksi:** kun kytkin on pois, Solkin lähetys kirjoittaa vain projektioon. Kausitauluissa ei
  silloin ole Solkilta tulleiden arvioijien kausia, ja tietosivu näyttää "Ei kirjattuja
  arviointikausia".
- **Miten:** avaa valikosta "Eräajojen hallinta", käynnistä ajo (Run now) ja tarkista tietosivulta,
  että kaudet näkyvät. Avaa kytkin vasta sen jälkeen.

### Solkin lähetys ei pyyhi Kielitutkintorekisterin omia kenttiä

- **Sääntö:** kenttä, jota Solki ei lähetä (puhelinnumero, passivointihetki), päivitetään vain
  Kielitutkintorekisterin omassa tallennuksessa (`Tallennuslahde.KITU`).
- **Miksi:** Solkin sanomassa näitä kenttiä ei ole, joten sen tallennus tyhjentäisi ne.

### Vahvistetun hakemuksen kirjanpitoriviä ei poisteta

- **Sääntö:** älä lisää tauluun `yki_arvioijahakemus` siivousta tai säilytysaikaa.
- **Miksi:** rivi on ainoa tieto siitä, että hakemus on jo käsitelty. Ilman sitä seuraava haku
  toisi hakemuksen uudelleen tarkistettavaksi.

### Lomakkeen kartoitus on ympäristökohtainen

- **Sääntö:** hakemuslomakkeen kysymysten tunnisteet ja vastausvaihtoehtojen arvot ovat
  tiedostossa `arvioijahakemuslomake.yml`, oma osio joka ympäristölle. Älä kirjoita niitä koodiin.
- **Miksi:** jokaisessa ympäristössä on oma lomake, ja Hakemuspalvelu luo tunnisteet lomakkeelle.
  Kun lomaketta muutetaan, kartoitus on päivitettävä, muuten hakemukset päätyvät virhesivulle.

### Hakemuksen ehdot tarkistetaan Hakemuspalvelussa

- **Sääntö:** ehto sille, mitkä hakemukset haetaan (`ArvioijahakemusKriteeri`), annetaan
  Hakemuspalvelun listaukselle. Älä tarkista muuttuvaa ehtoa Kielitutkintorekisterissä haun jälkeen.
- **Miksi:** vahvistettua hakemusta ei haeta uudelleen ja listaukselta poistunut hakemus poistuu
  itsestään. Näin Hakemuspalvelun tila pysyy ainoana totuutena.

### Hakemuspalvelun vastauksia ei kirjata lokiin

- **Sääntö:** älä kirjaa lokiin tai virhetauluun Hakemuspalvelun vastausta, jäsennysvirheen
  viestiä tai maksulistausta sellaisenaan.
- **Miksi:** hakemuksen siirrossa on henkilötunnus, jäsennysvirheen viesti voi toistaa syötteen
  arvon ja maksulistauksessa on maksulinkin salaisuus. Virhetauluun tallennettava arvo kulkee
  funktion `ArvioijahakemuksenVirhe.tallennettava` läpi.

### Säilytysajan poisto käynnistetään käsin

- **Sääntö:** älä anna poistoajolle tavallista aikataulua tarkistamatta ensin, mitä se poistaisi.
- **Miksi:** poisto on peruuttamaton.

## 6. Ylläpito

Yleinen ylläpito (lokit, hälytykset, deploy) on sivulla
[Ylläpito ja havainnointi](../technical/yllapito.md). Tässä on vain arvioijarekisteriä koskeva osa.

### Mistä näkee, mitä tapahtuu

| Mitä haluat tietää                       | Mistä                                                                                                |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Onko arvioijan muutos mennyt Solkiin     | Tietosivun Integraatiot-kortti: lähetysaika tai "Odottaa lähetystä", virhe ja yritysten määrä        |
| Mitkä lähetykset ovat epäonnistuneet     | Etusivun rivi "Arvioijien Solki-lähetyksen virheet" ja listan rajaus "Vain Solki-lähetyksen virheet" |
| Mitä hakemuksia odottaa                  | Etusivun rivit ja sivu `/yki/arvioijat/hakemukset`                                                   |
| Miksi hakemus ei tullut tarkistettavaksi | Sivu `/yki/arvioijat/hakemukset/virheet` ja hakemussivun "Muut käsittelemättömät hakemukset"         |
| Kuka muutti kautta ja milloin            | Tietosivun "Näytä muutoshistoria"                                                                    |
| Ovatko eräajot ajossa                    | Eräajojen hallinta `/db-scheduler`                                                                   |
| Onko arvioija merkitty kuolleeksi        | Tietosivun varoitus ja maanantain ilmoitus Slackissa                                                 |

### Tavalliset tukipyynnöt

- **"Hakemus ei näy tarkistettavissa."** Katso ensin virhesivu ja hakemussivun odottavat
  hakemukset. Jos hakemusta ei ole kummassakaan, tarkista, että se on Hakemuspalvelussa merkitty
  käsitellyksi ja hakukelpoiseksi. Jos haku ei tuo yhtään hakemusta, palvelukäyttäjältä voi puuttua
  lukuoikeus lomakkeen organisaatioon: Hakemuspalvelu vastaa silloin tyhjällä listalla eikä
  virheellä.
- **"Hakemus odottaa yksilöintiä."** Hakijaa ei ole yksilöity oppijanumerorekisterissä.
  Yksilöinti tehdään siellä, ja hakemus tulee tarkistettavaksi seuraavalla haulla.
- **"Kaikki hakemukset ovat virhesivulla."** Hakemuslomaketta on muutettu, eikä kartoitus vastaa
  sitä. Päivitä `arvioijahakemuslomake.yml`.
- **"Muutos ei näy Solkissa."** Katso Integraatiot-kortin virhe. Painike "Lähetä uudelleen Solkiin"
  yrittää heti uudelleen.
- **"Kausi on kirjattu väärin."** Virkailija korjaa sen tietosivulta: "Muokkaa" tai, jos kausi
  kuuluu toiselle henkilölle, "Poista".
- **"Sama ilmoitus kuolleesta arvioijasta tulee joka viikko."** Ilmoitus toistuu, kunnes
  arvioijan kaudet on passivoitu.

### Kytkimen avaaminen ympäristössä

Kytkimet ovat ympäristön asetustiedostossa (`application-<ympäristö>.properties`), ja muutos
tulee voimaan deployssa.

- Muokkaus: `kitu.yki.arvioijarekisteri.muokkaus.enabled=true`
- Hakemusten haku: `kitu.ataru.service.url` ja ympäristön osio tiedostossa
  `arvioijahakemuslomake.yml`
- Automaattinen lähetys Solkiin: `kitu.yki.arvioijarekisteri.integraatio.enabled=true`. Aja sitä
  ennen kausien synkronointi (ks. ansat).

## 7. Kokeile itse

Harjoitus ajetaan paikallisesti ilman AWS-tunnuksia ja ulkoisia palveluita. Offline-profiilissa
muokkaus on käytössä ja automaattinen Solki-lähetys ei, eli tilanne vastaa käyttöönoton
välivaihetta. Hakemuspalvelun korvaa `MockAtaruClient`, joka tarjoaa kolme hakemusta, ja Solkin
korvaa `SolkiStubController`.

### Käynnistys

```shell
docker compose up -d db
./scripts/start_offline_dev.sh ./scripts/start_local_server.sh
```

Avaa `http://localhost:8080/kielitutkinnot`, valitse testikirjautumissivulta käyttäjä ja avaa
valikosta "Arvioijat".

### Solki lähettää arvioijan

```shell
B=http://localhost:8080/kielitutkinnot

# Solkin roolissa toimiva testitoken. Se on voimassa minuutin, joten hae uusi tarvittaessa.
TOKEN=$(curl -s -X POST $B/dev/oauth/token \
  -d grant_type=client_credentials -d client_id=SOLKI -d client_secret=x | jq -r .access_token)

curl -s $B/schema-examples/yki-arvioija.json > arvioija.json

laheta() {
  curl -s -w ' [%{http_code}]\n' -X POST $B/yki/api/arvioija \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' --data-binary @"$1"
}

laheta arvioija.json   # {"result":"OK"} [200]
```

Listalla on nyt Petro Testi Kivinen-Testi kahdella rivillä, suomi ja ruotsi, molemmat tilassa
"Passivoitu", koska esimerkin kaudet ovat päättyneet. Avaa tietosivu ("Näytä"): kohdassa
Arviointikaudet lukee "Ei kirjattuja arviointikausia", koska Solkin lähetys kirjoitti vain
projektioon.

Pakollisen kentän puuttuminen hylkää lähetyksen:

```shell
jq 'del(.katuosoite)' arvioija.json > virheellinen.json

laheta virheellinen.json   # {"statusCode":"400 BAD_REQUEST","errors":[…],"result":"Failed"} [400]
```

### Kaudet projektiosta

Avaa valikosta "Eräajojen hallinta" ja käynnistä "Synkronoi YKI-arvioijien kaudet
arviointioikeuksista" (Run now). Lataa tietosivu uudelleen: arvioijalla on nyt kaksi päättynyttä
kautta. Tämä on se vaihe, joka ajetaan ympäristössä ennen integraatiokytkimen avaamista.

### Hakemus tarkistettavaksi

Avaa arvioijalistalta "Käsittelemättömät hakemukset" ja paina "Hae uudet hakemukset". Kolme
hakemusta päätyy kolmeen eri paikkaan:

- **Tarkistettava:** Kivinen-Testin hakemus, haetut oikeudet suomi PT ja KT sekä ruotsi YT,
  päätösmaksu maksettu.
- **Odottaa yksilöintiä:** hakemus, jonka hakijalla ei ole oppijanumeroa. Se näkyy kohdassa "Muut
  käsittelemättömät hakemukset".
- **Virheellinen:** hakemus, jonka vastauksia kartoitus ei tunne. Avaa "Katso virheet": sivu
  luettelee jokaisen virheellisen vastauksen.

Avaa tarkistettava hakemus ("Tarkista"). Lomake on esitäytetty hakemuksen ja
oppijanumerorekisterin tiedoilla, ja kauden alkupäivänä on tämä päivä. Paina "Vahvista ja tallenna
rekisteriin" täyttämättä ASHA-numeroa: lomake ilmoittaa, että numero on pakollinen. Kirjoita
numero (esimerkiksi `OPH-1234-2026`) ja vahvista.

- Arvioijalla on uusi voimassa oleva kausi kahdelle kielelle ja kaksi päättynyttä kautta.
- Listalla hänen rivinsä ovat nyt tilassa "Aktiivinen": projektio näyttää jokaiselta kieleltä
  voimassa olevan kauden.
- Hakemus on poistunut tarkistettavista. Paina "Hae uudet hakemukset" uudelleen: se ei palaa.

### Lisää arvioija käsin

Käsin lisäys on korjaustoiminto. Tässä sillä saa nopeasti arvioijan, jolla kokeilla lähetystä ja
kausia.

Valitse arvioijalistalta "Lisää arvioija" ja hae oppijanumerolla `1.2.246.562.24.33342764709`.
Täytä osoite, valitse kauden alkupäiväksi tämä päivä, rastita suomen perus- ja keskitaso ja
tallenna.

Tietosivun Integraatiot-kortissa lukee "Odottaa lähetystä", koska automaattinen lähetys ei ole
käytössä. Paina "Lähetä uudelleen Solkiin": kortissa on nyt lähetysaika ja Solki-tunnus `A00001`,
jonka Solkin korvike palauttaa. Palvelimen lokissa on rivi "Solki-stubi vastaanotti arvioijan".

### Toinen kausi ja passivointi

Paina tietosivulla "Lisää arviointikausi".

- Valitse sama alkupäivä ja suomen ylin taso. Tallennus hylätään: henkilöllä on jo kausi samoilla
  päivillä, ja kieli pitää lisätä siihen.
- Valitse alkupäiväksi päivä kuukauden päästä ja ruotsin keskitaso. Kausi tallentuu tilaan "Alkaa
  myöhemmin", ja Integraatiot-kortissa lukee taas "Odottaa lähetystä".

Paina voimassa olevan kauden kohdalla "Passivoi" ja vahvista. Kauden päättymispäivä on nyt tämä
päivä, ja tila on "Aktiivinen" päivän loppuun. "Näytä muutoshistoria" näyttää jokaisen
toimenpiteen ja sen tekijän.

### Kuolleeksi merkitty arvioija

Lisää arvioija oppijanumerolla `1.2.246.562.24.99000000194`. Tämä testihenkilö on merkitty
oppijanumerorekisterin korvikkeessa kuolleeksi, ja tietosivu varoittaa siitä heti tallennuksen
jälkeen.

Käynnistä eräajojen hallinnasta "Tarkista YKI-arvioijien tila oppijanumerorekisterista".
Paikallisesti ilmoituskanavaa ei ole, joten ilmoitus kirjataan palvelimen lokiin: siinä on linkki
arvioijan tietosivulle ja syy, ei nimeä eikä oppijanumeroa.

### Kokeiltavaa itse

- Passivoi kuolleeksi merkityn arvioijan kausi ja aja tarkistus uudelleen. Miksi arvioija on
  ilmoituksessa vielä tänään?
- Lataa listan CSV ja vertaa sarakkeita listaan.
- Aseta katkaisukohta metodiin `ArvioijahakemusHakuService.hae` ja seuraa, miten kukin kolmesta
  hakemuksesta päätyy omaan tilaansa.

## 8. Lisälukemista

Dokumentaatio:

- [Integraatiot](../technical/integraatiot.md): arvioijarekisterin tietovirrat, hakuprosessien
  kaaviot, Solki-lähetys ja Hakemuspalvelu
- [Rekisteristä lähtevät tiedot](../technical/lahtevat-tiedot.md): mitä Solkiin lähetetään
- [Eräajot](../db-scheduler): eräajojen kuvaukset ja käyttöliittymä
- `CLAUDE.md`: toteutuksen yksityiskohdat ja tehdyt päätökset

Testit, joista näkee toiminnan esimerkkeinä (`server/src/test/kotlin/fi/oph/kitu/yki/arvioijat/`):

| Aihe                                    | Testi                                                                   |
| --------------------------------------- | ----------------------------------------------------------------------- |
| Lisäys ja yhteystietojen muokkaus       | `YkiArvioijaLisaysTest`, `YkiArvioijaMuokkausTest`                      |
| Kaudet ja niiden säännöt                | `YkiArvioijaKausiTest`, `ArviointikausiTest`                            |
| Projektio ja tila                       | `KausiprojektioTest`, `RekisterointitilaTest`, `YkiArvioijaTilaSqlTest` |
| Kytkimet                                | `YkiArvioijaMuokkauskytkinTest`, `YkiArvioijaIntegraatiokytkinTest`     |
| Lähetys Solkiin                         | `solki/YkiArvioijaSolkiTest`, `YkiArvioijaKausiLahetysTest`             |
| Säilytysaika ja poisto                  | `YkiArvioijaSailytysaikaTest`                                           |
| Kuolleeksi merkityn arvioijan tarkistus | `MenehtyneidenArvioijienTarkistusTest`                                  |
| Hakemusten haku ja tilat                | `hakemus/ArvioijahakemusHakuServiceTest`                                |
| Hakemuksen tarkistus ja vahvistus       | `hakemus/ArvioijahakemusTarkistusServiceTest`                           |
| Lomakkeen kartoitus ympäristöittäin     | `hakemus/ArvioijahakemusLomakeTest`                                     |
| Koko polku selaimessa                   | `e2e/tests/yki/yki-arvioijat.spec.ts`, `yki-arvioijahakemukset.spec.ts` |
