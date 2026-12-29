# YKI-arvioijarekisteri

_Päivitetty viimeksi 29.12.2026. Sivu kuvaa Kielitutkintorekisterin tilaa tuona päivänä, eivätkä sen jälkeen tehdyt muutokset näy tässä._

| Agenda                                          |
| ----------------------------------------------- |
| 1. Mikä arvioijarekisteri on ja kuka tekee mitä |
| 2. Sanasto                                      |
| 3. Arvioijan elinkaari                          |
| 4. Tekninen yleiskuva                           |
| 5. Ylläpito                                     |
| 6. Kokeile itse                                 |
| Kysymykset                                      |
| 7. Lisälukemista                                |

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

| Osapuoli               | Rooli                                                                                                                                                      |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Hakija, arvioija       | Hakee arviointioikeutta tai sen jatkoa Hakemuspalvelun lomakkeella. Arvioi suorituksia Solkissa.                                                           |
| OPH-virkailija         | Käsittelee hakemuksen Hakemuspalvelussa, tarkistaa ja vahvistaa sen Kielitutkintorekisterissä ja ylläpitää kausia.                                         |
| Hakemuspalvelu         | OPH:n hakemusjärjestelmä (koodissa `ataru`), jossa arvioijahakemuslomake on. Kielitutkintorekisteri hakee hakemukset sieltä.                               |
| Solki                  | Jyväskylän yliopiston järjestelmä, jossa arvioijat arvioivat. Saa arvioijat ja kaudet Kielitutkintorekisteristä sekä arvioijakoulutukseen tulevat hakijat. |
| Kielitutkintorekisteri | Rekisteri: arvioijat, arviointikaudet ja arviointioikeudet.                                                                                                |
| Oppijanumerorekisteri  | Henkilön nimet ja oppijanumero. Sieltä haetaan myös syntymäaika Solkiin lähetettäväksi ja tieto siitä, onko henkilö kuollut.                               |

[![YKI-arvioijarekisteri — tietovirrat](../technical/kaaviot/yki-arvioijat.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/yki-arvioijat.svg)

Kaavio näyttää, mitä tietoa järjestelmien välillä liikkuu. Hakemuksen kulku toimijalta toiselle
on kuvattu prosessikaavioina osion 3 kohdassa [Hakuprosessi](#hakuprosessi).

Kolme asiaa, jotka kannattaa panna merkille:

- **Tieto kulkee Solkiin päin.** Suorituksissa Solki lähettää ja Kielitutkintorekisteri
  vastaanottaa. Arvioijarekisterissä Kielitutkintorekisteri on tavoitetilassa tiedon omistaja, ja
  Solki saa siltä jokaisen muutoksen.
- **Mikään ei synny itsestään.** Hakemus ei luo arvioijaa, vaan virkailija tarkistaa ja vahvistaa
  sen. Kuolleeksi merkitystä arvioijasta lähtee ilmoitus, mutta kaudet passivoi virkailija.
- **Käyttöönotto on kesken.** Kaksi feature flagia konfiguraatiossa ratkaisee, saako virkailija muokata tietoja
  ja lähetetäänkö tieto Solkiin automaattisesti. Ne avataan ympäristö kerrallaan.

### Käyttöönoton vaihe

Tilanne 29.12.2026:

| Ympäristö | Virkailija voi muokata | Automaattinen lähetys Solkiin | Hakemusten haku Hakemuspalvelusta | Koulutettavien lähetys Solkiin |
| --------- | ---------------------- | ----------------------------- | --------------------------------- | ------------------------------ |
| untuva    | kyllä                  | ei                            | ei                                | ei                             |
| QA        | kyllä                  | kyllä                         | kyllä                             | kyllä                          |
| tuotanto  | kyllä                  | kyllä                         | kyllä                             | kyllä                          |

Kun muokkaus ei ole käytössä, arvioijat näkyvät listalla ja CSV-latauksessa, mutta lisäys- ja
muokkaustoimintoja ei ole. Kun automaattinen lähetys ei ole käytössä, rajapinta ottaa Solkilta
vastaan arvioijan kaikki tiedot ja tallentaa lähetetyt arviointioikeudet kausiksi. Tämä vastaanotto poistuu: kun
arvioijarekisterin master on Kielitutkintorekisterissä, Solki ei enää lähetä arvioijien tietoja.

## 2. Sanasto

| Termi                     | Merkitys                                                                                                                  | Koodissa                                                                         |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| Arvioija                  | Henkilö rekisterissä: oppijanumero, nimet ja yhteystiedot.                                                                | `YkiArvioijaEntity`, taulu `yki_arvioija`                                        |
| Arviointioikeus           | Oikeus arvioida yhtä kieltä yhdellä tai useammalla tasolla.                                                               | `Kausioikeus`, taulu `yki_arvioija_arviointikausi_oikeus`                        |
| Arviointikausi            | Viiden vuoden jakso, jolle arviointioikeudet on myönnetty. Kaudella on alku- ja päättymispäivä ja yksi tai useampi kieli. | `YkiArviointikausiEntity`, taulu `yki_arvioija_arviointikausi`, `Arviointikausi` |
| Jatkokausi                | Kausi, joka alkaa arvioijan ensimmäisen rekisteröintipäivän jälkeen.                                                      | `jatkorekisterointi`                                                             |
| ASHA-numero               | Hallintopäätöksen numero, jonka virkailija kirjaa kaudelle.                                                               | `asha_numero`                                                                    |
| Tila                      | Aktiivinen, Passivoitu tai Alkaa myöhemmin. Lasketaan kauden päivistä.                                                    | `Rekisterointitila`                                                              |
| Passivointi               | Kauden päättäminen kesken: päättymispäiväksi tulee passivointipäivä.                                                      | `passivoiKausi`, `passivoiArvioija`                                              |
| Muutosloki                | Tietosivun "Muutoshistoria": kausiin tehdyt toimenpiteet, tekijä ja aika.                                                 | taulu `yki_arvioija_kausi`                                                       |
| Solki-tunnus              | Solkin arvioijalle antama tunnus, jonka Solki palauttaa lähetyksen vastauksessa.                                          | `yki_arvioija.solki_tunnus`                                                      |
| Säilytysaika              | Aika viimeisen kauden päättymisestä siihen, kun merkinnän henkilötiedot poistetaan. Säännöstä ei ole vielä päätetty.      | `Sailytysaika`                                                                   |
| Koulutettava              | Hakija, jonka hakemus on vielä käsittelyssä ja joka lähetetään Solkiin arvioijakoulutusta varten. Ei ole arvioija.        | `KoulutettavienLahetysService`, `SolkiArvioijaRequest.koulutettava`              |
| Hakemusten kirjanpito     | Tieto siitä, mitkä hakemukset on jo käsitelty, jottei niitä haeta uudelleen.                                              | `ArvioijahakemuksenTila`, taulu `yki_arvioijahakemus`                            |
| Lomakkeen kartoitus       | Asetus, joka kertoo, mikä hakemuslomakkeen kysymys ja vastausvaihtoehto vastaa mitäkin kieltä ja tasoa.                   | `ArvioijahakemusLomake`, `arvioijahakemuslomake.yml`                             |
| Muokkauksen feature flag  | Asetus, joka avaa virkailijan lisäys- ja muokkaustoiminnot.                                                               | `kitu.yki.arvioijarekisteri.muokkaus.enabled`                                    |
| Integraation feature flag | Asetus, joka avaa automaattisen lähetyksen Solkiin.                                                                       | `kitu.yki.arvioijarekisteri.integraatio.enabled`, `ArvioijarekisteriAsetukset`   |

## 3. Arvioijan elinkaari

### Miten arvioija tulee rekisteriin

Tavallisesti hakemuksen kautta.

| Reitti        | Mitä tapahtuu                                                                                                                                                |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Hakemus       | Kielitutkintorekisteri hakee hakemuksen Hakemuspalvelusta tarkistettavaksi. Virkailija tarkistaa tiedot ja vahvistaa, jolloin arvioija ja kausi tallentuvat. |
| Lisäys käsin  | Vain tietojen korjaamiseen. Virkailija hakee henkilön oppijanumerolla, täydentää yhteystiedot, kauden alkupäivän ja arviointioikeudet ja tallentaa.          |
| Solki -> Kitu | Aiempi tapa, jossa master data on Solkissa. Poistumassa käytössä.                                                                                            |

Henkilön nimet tulevat oppijanumerorekisteristä, ja lomake esitäyttää sieltä myös yhteystiedot.
Henkilöllä on oltava oppijanumero: yksilöimätöntä henkilöä ei voi lisätä.

### Hakuprosessi

Kolme prosessikaaviota näyttävät, kuka tekee mitä ja missä järjestyksessä, kun arviointioikeutta
haetaan. Nuoli on prosessin järjestys, ei tiedonsiirto.

Uuden arvioijan hakuprosessi:

[![YKI — uuden arvioijan hakuprosessi](../technical/kaaviot/yki-arvioijahakemus-prosessi.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/yki-arvioijahakemus-prosessi.svg)

Jatkohakemus, jolla arvioija hakee uutta kautta. Lomake on sama, mutta arvioijakoulutuksen korvaa
Solkin todistus arviointiaktiivisuudesta:

[![YKI — arvioijan jatkohakemuksen prosessi](../technical/kaaviot/yki-arvioijan-jatkohakemus-prosessi.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/yki-arvioijan-jatkohakemus-prosessi.svg)

Nämä kaksi kaaviota kuvaavat tavoitetilan, josta OPH ja Solki ovat sopineet. Kielitutkintorekisterin
osuus on toteutettu: koulutettavien lähetys Solkiin, hakemusten haku tarkistettaviksi ja
virkailijan vahvistus. Toteuttamatta on jatkohakijan lähetys uudelleen koulutettavaksi, eikä
päätösmaksua voi vielä laskuttaa arvioijahakemuslomakkeelta. Kaavioiden `?`-merkinnät ovat
selvitettäviä asioita, jotka on lueteltu sivulla
[Integraatiot](../technical/integraatiot.md#yki--uuden-arvioijan-hakuprosessi).

Kolmas kaavio kuvaa nykyisen toteutuksen ja näyttää vain sen, missä prosessi poikkeaa, kun hakija
on täyttänyt hakemuksen ilman vahvaa tunnistautumista. Hakemus odottaa, kunnes henkilö on yksilöity
oppijanumerorekisterissä:

[![YKI — arvioijahakemus ilman vahvaa tunnistautumista](../technical/kaaviot/yki-arvioijahakemus-yksilointi-prosessi.svg)](https://raw.githubusercontent.com/Opetushallitus/kielitutkintorekisteri/refs/heads/main/docs/technical/kaaviot/yki-arvioijahakemus-yksilointi-prosessi.svg)

### Hakemuksen käsittely

Hakemukset haetaan öisin ja hakemussivun painikkeesta. Haku pyytää Hakemuspalvelulta ne
arvioijahakemuslomakkeen hakemukset, jotka virkailija on siellä merkinnyt käsitellyiksi ja
joiden kielitaitovaatimuksen hän on merkinnyt täyttyväksi. Kun yöajo tuo uusia hakemuksia
tarkistettaviksi, Kielitutkintorekisteri lähettää niistä ilmoituksen Slackiin.

Samassa ajossa Kielitutkintorekisteri voi lähettää Solkiin arvioijakoulutusta varten hakijat, joiden
hakemus on Hakemuspalvelussa vielä käsittelyssä ja joiden kielitaitovaatimus täyttyy. Hakija
lähetetään samalla sanomalla kuin arvioija, mutta tilassa `KOULUTETTAVA` ja ilman kauden päiviä.
Koulutettavasta ei synny arvioijaa eikä tarkistettavaa hakemusta. Lähetyksen osoite on oma asetuksensa
(`kitu.yki.arvioijarekisteri.koulutettavat.baseUrl`). Se on asetettu QA:ssa ja tuotannossa, joissa
koulutettavat lähetetään samaan Solki-ympäristöön kuin arvioijat.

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

Kausien säännöt:

- Arvioijalla voi olla samaan aikaan useampi kausi, kunhan niillä ei ole yhteistä kieltä.
- Samalla kielellä kaudet eivät saa olla päällekkäin.
- Kahdella kaudella ei voi olla samoja päiviä. Uusi kieli samoille päiville lisätään olemassa
  olevaan kauteen.
- Alkupäivä voi olla enintään vuoden päässä tulevaisuudessa.

### Lähetys Solkiin

Jokainen Kielitutkintorekisterissä tehty tallennus vie arvioijan lähetysjonoon. Kun
integraation feature flag on päällä:

1. Tallennuksen jälkeen tehdään heti yksi lähetysyritys, ja virkailija näkee tuloksen tietosivulla.
2. Epäonnistunutta lähetystä yritetään uudelleen 15 minuutin välein, enintään kolme kertaa.
3. Sen jälkeen lähetystä yritetään kerran yössä, kunnes se onnistuu.

Sanomassa ovat joka kerta arvioijan yhteystiedot ja kaikki kaudet, myös päättyneet. Solki
palauttaa arvioijan Solki-tunnuksen, joka tallennetaan.

Kun feature flag on pois, arvioija jää jonoon. Tietosivun painike "Lähetä uudelleen Solkiin" lähettää
yhden arvioijan silloinkin.

### Arvioija poistuu rekisteristä

| Tilanne                                                                 | Mitä tapahtuu                                                                                        |
| ----------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Arvioijan viimeinen kausi on päättynyt tai arvioija on passivoitu       | Seuraava yöllinen eräajo poistaa merkinnän henkilötiedot, ja Solkille lähetetään poistoilmoitus.     |
| Arvioija on merkitty kuolleeksi tai passivoitu oppijanumerorekisterissä | Viikoittainen eräajo lähettää ilmoituksen Slackiin ja sähköpostiin. Virkailija passivoi kaudet itse. |

Säilytysajan säännöstä ei ole vielä päätetty, joten nykyinen toteutus voi muuttua. Säilytysaika on
asetus, joka on kaikissa ympäristöissä nolla: henkilötiedot poistetaan ensimmäisellä eräajolla
viimeisen kauden päättymisen jälkeen. Passivointi päättää kaudet tähän päivään, joten passivoitu
arvioija poistuu näkyvistä seuraavana yönä.

Merkintää ei poisteta. Eräajo tyhjentää nimet, yhteystiedot, Solki-tunnuksen ja kausien
ASHA-numerot. Oppijanumero sekä kaudet, kielet, tasot ja päivät jäävät. Anonymisoitu merkintä ei
näy laskureissa eikä tietosivulla. Listalla ja CSV:ssä se näkyy vain rajauksella "Näytä
anonymisoidut arvioijat", jolloin CSV:hen tulee viimeiseksi sarakkeeksi anonymisointihetki.
Jos sama henkilö lisätään myöhemmin uudelleen, vanha merkintä palaa kausineen, joten ensimmäinen
rekisteröintipäivä säilyy ja uusi kausi ei saa olla päällekkäin vanhan kanssa.

## 4. Tekninen yleiskuva

Koodi on näissä paketeissa:

- `yki/arvioijat/` — arvioijat, kaudet, lista, lomakkeet ja eräajot
- `yki/arvioijat/hakemus/` — hakemusten haku, tarkistus, virheet ja kirjanpito
- `yki/arvioijat/solki/` — lähetys Solkiin
- `ataru/` — Hakemuspalvelun asiakas
- `ilmoitukset/` — ilmoitukset Slackiin ja sähköpostiin

### Taulut

| Taulu                                | Sisältö                                                                                          |
| ------------------------------------ | ------------------------------------------------------------------------------------------------ |
| `yki_arvioija`                       | Arvioija: oppijanumero, nimet, yhteystiedot, passivointihetki ja Solki-lähetyksen tila           |
| `yki_arvioija_arviointikausi`        | Kausi: alku- ja päättymispäivä ja ASHA-numero                                                    |
| `yki_arvioija_arviointikausi_oikeus` | Kauden arviointioikeudet: kieli ja tasot                                                         |
| `yki_arvioija_kausi`                 | Muutosloki                                                                                       |
| `yki_arvioija_poisto`                | Solkille lähtevät poistoilmoitukset, kunnes ne on toimitettu                                     |
| `yki_arvioijahakemus_tarkistettava`  | Tarkistusta odottavat hakemukset                                                                 |
| `yki_arvioijahakemus_virhe`          | Hakemukset, joita ei voitu ottaa tarkistettaviksi, ja virheen syy                                |
| `yki_arvioijahakemus`                | Kirjanpito: yksilöintiä odottavat, vahvistettavana olevat ja vahvistetut hakemukset              |
| `yki_arvioijahakemus_koulutettava`   | Kirjanpito Solkiin lähetetyistä koulutettavista, jottei muuttumatonta hakijaa lähetetä uudelleen |

Henkilötunnusta ei tallenneta hakemuksista eikä käsin lisätyistä arvioijista.

### Lista johdetaan kausista

Kaudet ovat arviointioikeuksien ainoa tallennuspaikka. Lista ja CSV-lataus näyttävät yhden rivin
arvioijan kieltä kohden, ja rivi johdetaan kausista joka kerta, kun sivu ladataan
(`Arviointioikeusnakyma`). Jokaiselle kielelle valitaan yksi kausi: voimassa oleva, muuten tuleva,
muuten viimeksi päättynyt. Samasta kyselystä tulevat rivin tila, jatkorekisteröinti ja ensimmäinen
rekisteröintipäivä.

Koska riviä ei tallenneta, se vastaa aina kausia ja kuluvaa päivää. Kun kielen kausi vaihtuu
seuraavaan, lista näyttää uuden kauden heti, eikä mitään tarvitse päivittää eräajolla.

### Rajapinnat

| Suunta | Kutsu                                                                     | Tarkoitus                                                                                                                    |
| ------ | ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| sisään | `POST /yki/api/arvioija` (OAuth2)                                         | Solki lähettää arvioijan. Poistuu, kun master on Kielitutkintorekisterissä: Solki ei silloin enää lähetä arvioijien tietoja. |
| ulos   | `POST {kitu.yki.baseUrl}arvioija` (Basic)                                 | Arvioija ja kaudet Solkiin (`SolkiArvioijaRequest`) sekä poistoilmoitus (`SolkiArvioijaPoistoRequest`)                       |
| ulos   | `POST {kitu.yki.arvioijarekisteri.koulutettavat.baseUrl}arvioija` (Basic) | Koulutettava hakija Solkiin samalla sanomalla, tilassa `KOULUTETTAVA`                                                        |
| ulos   | Hakemuspalvelu, `…/lomake-editori/api/…` (CAS)                            | Hakemusten listaus, hakemusten sisältö ja päätösmaksun tila                                                                  |
| ulos   | Oppijanumerorekisteri                                                     | Henkilön tiedot lomakkeelle, syntymäaika Solki-sanomaan ja viikoittainen tarkistus                                           |
| sisään | `GET /yki/api/arvioijat` (virkailijan istunto)                            | Listan CSV-lataus                                                                                                            |

Solkiin lähtevät kentät on lueteltu sivulla
[Rekisteristä lähtevät tiedot](../technical/lahtevat-tiedot.md#solki-arvioija).

### Näkymät

| Polku                                      | Sivu                                                                                |
| ------------------------------------------ | ----------------------------------------------------------------------------------- |
| `/yki/arvioijat`                           | Lista: yksi rivi arvioijan kieltä kohden, haku, rajaus ja CSV                       |
| `/yki/arvioijat/{id}`                      | Tietosivu: henkilötiedot, kaudet, muutoshistoria ja Integraatiot-kortti             |
| `/yki/arvioijat/uusi`                      | Lisäys: haku oppijanumerolla ja lomake                                              |
| `/yki/arvioijat/{id}/muokkaa`              | Yhteystietojen muokkaus                                                             |
| `/yki/arvioijat/{id}/kaudet/…`             | Kauden lisäys, muokkaus, passivointi ja poisto                                      |
| `/yki/arvioijat/hakemukset`                | Tarkistettavat hakemukset, muut käsittelemättömät ja painike "Hae uudet hakemukset" |
| `/yki/arvioijat/hakemukset/{oid}/tarkista` | Hakemuksen tarkistus ja vahvistus                                                   |
| `/yki/arvioijat/hakemukset/virheet`        | Virheelliset hakemukset                                                             |

Etusivun kortissa "Yleinen kielitutkinto: arvioijat" on arvioijien määrä sekä rivit "Arvioijien Solki-lähetyksen virheet",
"Tarkistettavat arvioijahakemukset" ja "Virheelliset arvioijahakemukset".

### Eräajot

| Eräajo                                                   | Aikataulu                               | Tehtävä                                                                                                                                                                                   |
| -------------------------------------------------------- | --------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Hae YKI-arvioijahakemukset atarusta                      | öisin klo 4.00                          | Hakee hakemukset tarkistettaviksi ja ilmoittaa uusista Slackiin. Lähettää koulutettavat Solkiin, jos niiden osoite on asetettu. On olemassa vain, kun Hakemuspalvelun osoite on asetettu. |
| Laheta YKI-arvioijat Solkiin                             | 15 minuutin välein                      | Lähettää jonon. On olemassa vain, kun integraation feature flag on päällä.                                                                                                                |
| Laheta epaonnistuneet YKI-arvioijat Solkiin              | öisin klo 2.15                          | Yrittää kaikkia lähettämättömiä. On olemassa vain, kun integraation feature flag on päällä.                                                                                               |
| Tarkista YKI-arvioijien tila oppijanumerorekisterista    | maanantaisin klo 7.00                   | Ilmoittaa arvioijista, jotka on merkitty kuolleiksi tai passivoitu.                                                                                                                       |
| Anonymisoi sailytysajan ylittaneet YKI-arvioijamerkinnat | öisin klo 4.15, untuvassa tunnin välein | Poistaa henkilötiedot arvioijilta, joiden viimeinen kausi on päättynyt.                                                                                                                   |

### Käyttöoikeudet ja salaisuudet

| Toiminto                                  | Vaatimus                                                                         |
| ----------------------------------------- | -------------------------------------------------------------------------------- |
| Lista, tietosivu ja CSV                   | virkailijan `READ`-oikeus                                                        |
| Lisäys, muokkaus, kaudet ja käsin lähetys | arvioijarekisterin oikeus ja muokkauksen feature flag päällä                     |
| Hakemussivut                              | arvioijarekisterin oikeus; haku ja tarkistus vaativat muokkauksen feature flagin |
| `POST /yki/api/arvioija`                  | OAuth2-oikeus `YKI_TALLENNUS`                                                    |

Arvioijarekisterin oikeus on Otuvan käyttöoikeus `YKI_ARVIOIJAREKISTERI_KIRJOITUS`
(`Authority.YKI_ARVIOIJAREKISTERI`). Se on erillinen Solkin `YKI_TALLENNUS`-oikeudesta, joten
Solkin palvelukäyttäjä ei pääse muokkaamaan rekisteriä käyttöliittymän kautta.

Solki-lähetys käyttää samoja tunnuksia kuin YKI-suoritusten rajapinta (`yki-api-user`,
`yki-api-password`), ja koulutettavien lähetys käyttää oletuksena niitä myös. Hakemuspalveluun kirjaudutaan palvelukäyttäjällä (`palvelukayttaja-password`),
jolla on oltava lukuoikeus lomakkeen omistavaan organisaatioon.

## 5. Ylläpito

Yleinen ylläpito (lokit, hälytykset, deploy) on sivulla
[Ylläpito ja havainnointi](../technical/yllapito.md). Tässä on vain arvioijarekisteriä koskeva osa.

### Feature flagin avaaminen ympäristössä

Feature flagit ovat ympäristön asetustiedostossa (`application-<ympäristö>.properties`), ja muutos
tulee voimaan deployssa.

- Muokkaus: `kitu.yki.arvioijarekisteri.muokkaus.enabled=true`
- Hakemusten haku: `kitu.ataru.service.url` ja ympäristön osio tiedostossa
  `arvioijahakemuslomake.yml`
- Automaattinen lähetys Solkiin: `kitu.yki.arvioijarekisteri.integraatio.enabled=true`
- Koulutettavien lähetys Solkiin: `kitu.yki.arvioijarekisteri.koulutettavat.baseUrl`

## 6. Kokeile itse

Harjoitus ajetaan paikallisesti ilman AWS-tunnuksia ja ulkoisia palveluita. Offline-profiilissa
muokkaus on käytössä ja automaattinen Solki-lähetys ei, eli tilanne vastaa käyttöönoton
välivaihetta. Hakemuspalvelun korvaa `MockAtaruClient`, joka tarjoaa kolme käsiteltyä hakemusta ja
yhden käsittelyssä olevan, ja Solkin korvaa `SolkiStubController`. Koulutettavien lähetys on
offline-profiilissa päällä, ja sekin menee Solkin korvikkeelle.

### Käynnistys

```shell
docker compose up -d db
./scripts/start_offline_dev.sh ./scripts/start_local_server.sh
```

Avaa `http://localhost:8080/kielitutkinnot`, valitse testikirjautumissivulta käyttäjä ja avaa
valikosta "Arvioijat".

### Solki lähettää arvioijan

Tämä vaihe näyttää käyttöönoton välivaiheen. Rajapinta poistuu, kun arvioijarekisterin master on
Kielitutkintorekisterissä, koska Solki ei silloin enää lähetä arvioijien tietoja.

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
Arviointikaudet on kaksi päättynyttä kautta, yksi kummallekin kielelle, koska esimerkissä kielillä
on eri päivät.

Pakollisen kentän puuttuminen hylkää lähetyksen:

```shell
jq 'del(.katuosoite)' arvioija.json > virheellinen.json

laheta virheellinen.json   # {"statusCode":"400 BAD_REQUEST","errors":[…],"result":"Failed"} [400]
```

### Hakemus tarkistettavaksi

Avaa arvioijalistalta "Käsittelemättömät hakemukset" ja paina "Hae uudet hakemukset". Kolme
hakemusta päätyy kolmeen eri paikkaan:

- **Tarkistettava:** Kivinen-Testin hakemus, haetut oikeudet suomi PT ja KT sekä ruotsi YT,
  päätösmaksu maksettu.
- **Odottaa yksilöintiä:** hakemus, jonka hakijalla ei ole oppijanumeroa. Se näkyy kohdassa "Muut
  käsittelemättömät hakemukset".
- **Virheellinen:** hakemus, jonka vastauksia kartoitus ei tunne. Avaa "Katso virheet": sivu
  luettelee jokaisen virheellisen vastauksen.

Neljäs hakemus on Hakemuspalvelussa vielä käsittelyssä, joten se ei näy sivulla. Sama painallus
lähetti sen hakijan Solkiin koulutettavana: palvelimen lokissa on rivi "Solki-stubi vastaanotti
arvioijan 1.2.246.562.24.20281155246". Paina "Hae uudet hakemukset" uudelleen: riviä ei tule
toista, koska hakijan tiedot eivät ole muuttuneet.

Avaa tarkistettava hakemus ("Tarkista"). Lomake on esitäytetty hakemuksen ja
oppijanumerorekisterin tiedoilla, ja kauden alkupäivänä on tämä päivä. Paina "Vahvista ja tallenna
rekisteriin" täyttämättä ASHA-numeroa: lomake ilmoittaa, että numero on pakollinen. Kirjoita
numero (esimerkiksi `OPH-1234-2026`) ja vahvista.

- Arvioijalla on uusi voimassa oleva kausi kahdelle kielelle ja kaksi päättynyttä kautta.
- Listalla hänen rivinsä ovat nyt tilassa "Aktiivinen": lista näyttää jokaiselta kieleltä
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
oppijanumerorekisterin korvikkeessa kuolleeksi, ja tietosivu varoittaa heti tallennuksen jälkeen,
että henkilö on passivoitu oppijanumerorekisterissä.

Käynnistä eräajojen hallinnasta "Tarkista YKI-arvioijien tila oppijanumerorekisterista".
Paikallisesti ilmoituskanavaa ei ole, joten ilmoitus kirjataan palvelimen lokiin: siinä on linkki
arvioijan tietosivulle, ei nimeä eikä oppijanumeroa. Sekä ilmoitus että varoitus puhuvat aina
passivoinnista eivätkä mainitse kuolemaa.

### Kokeiltavaa itse

- Passivoi kuolleeksi merkityn arvioijan kausi ja aja tarkistus uudelleen. Miksi arvioija on
  ilmoituksessa vielä tänään?
- Lataa listan CSV ja vertaa sarakkeita listaan.
- Aseta katkaisukohta metodiin `ArvioijahakemusHakuService.hae` ja seuraa, miten kukin kolmesta
  hakemuksesta päätyy omaan tilaansa.

## 7. Lisälukemista

Dokumentaatio:

- [Integraatiot](../technical/integraatiot.md): arvioijarekisterin tietovirrat, hakuprosessien
  kaaviot ja niiden selvitettävät asiat, Solki-lähetys, koulutettavat ja Hakemuspalvelu
- [Rekisteristä lähtevät tiedot](../technical/lahtevat-tiedot.md): mitä Solkiin lähetetään
- [Eräajot](../db-scheduler): eräajojen kuvaukset ja käyttöliittymä
- `CLAUDE.md`: toteutuksen yksityiskohdat ja tehdyt päätökset

Testit, joista näkee toiminnan esimerkkeinä (`server/src/test/kotlin/fi/oph/kitu/yki/arvioijat/`):

| Aihe                                    | Testi                                                                           |
| --------------------------------------- | ------------------------------------------------------------------------------- |
| Lisäys ja yhteystietojen muokkaus       | `YkiArvioijaLisaysTest`, `YkiArvioijaMuokkausTest`                              |
| Kaudet ja niiden säännöt                | `YkiArvioijaKausiTest`, `ArviointikausiTest`                                    |
| Listan rivi ja tila                     | `ArviointioikeusnakymaTest`, `RekisterointitilaTest`, `YkiArvioijaTilaSqlTest`  |
| Solkin lähettämä arvioija               | `YkiArvioijaSolkinLahetysTest`                                                  |
| Feature flagit                          | `YkiArvioijaMuokkauskytkinTest`, `YkiArvioijaIntegraatiokytkinTest`             |
| Lähetys Solkiin                         | `solki/YkiArvioijaSolkiTest`, `YkiArvioijaKausiLahetysTest`                     |
| Säilytysaika ja anonymisointi           | `YkiArvioijaSailytysaikaTest`, `SailytysaikaTest`                               |
| Kuolleeksi merkityn arvioijan tarkistus | `MenehtyneidenArvioijienTarkistusTest`                                          |
| Hakemusten haku ja tilat                | `hakemus/ArvioijahakemusHakuServiceTest`                                        |
| Koulutettavien lähetys                  | `hakemus/KoulutettavienLahetysServiceTest`, `solki/SolkiKoulutettavaClientTest` |
| Hakemuksen tarkistus ja vahvistus       | `hakemus/ArvioijahakemusTarkistusServiceTest`                                   |
| Lomakkeen kartoitus ympäristöittäin     | `hakemus/ArvioijahakemusLomakeTest`                                             |
| Koko polku selaimessa                   | `e2e/tests/yki/yki-arvioijat.spec.ts`, `yki-arvioijahakemukset.spec.ts`         |
