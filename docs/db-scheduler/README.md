# Eräajot

Kielitutkintorekisteri käyttää [DB Scheduler](https://github.com/kagkarlsson/db-scheduler)-teknologiaa eräajojen ajastamiseen ja ajamiseen.

Eräajot määritellään koodilla ja niiden aikataulutus tulee tavallisesti properties-tiedostoista.

Osa ajoista on tarkoitettu vain käsin käynnistettäviksi. Niille on annettu harvinainen oikea
cron-lauseke (`0 0 0 29 2 ?` eli karkausvuoden 29.2.) eikä `-`-arvoa: db-scheduler ei luo
`scheduled_tasks`-riviä pois kytketylle ajolle, jolloin tehtävä ei näkyisi tässä
käyttöliittymässä lainkaan eikä sitä voisi käynnistää.

![DB Scheduler UI](./db-scheduler.png)

Eräajot voi käynnistää myös manuaalisesti ja niiden ajohistoriaa tarkastella käyttöliittymästä, joka löytyy seuraavista osoitteista:

- [Untuva](https://virkailija.untuvaopintopolku.fi/kielitutkinnot/db-scheduler)
- [QA](https://virkailija.testiopintopolku.fi/kielitutkinnot/db-scheduler)
- [Tuotanto](https://virkailija.opintopolku.fi/kielitutkinnot/db-scheduler)
- [Paikallinen kehitysympäristö](http://localhost:8080/kielitutkinnot/db-scheduler)

## Yleinen kielitutkinto

### Lähetä YKI-suoritukset KOSKI-palveluun

Lähettää KOSKI-järjestelmään ne yleisen kielitutkinnon suoritukset, joita ei ole aiemmin siirretty onnistuneesti.

### Lähetä YKI-arviointitilat KIOS-palveluun

Lähettää ilmoittautumisjärjestelmään (KIOS) sellaiset yleisen kielitutkinnon arviointitilat, joita ei aiemmin ole
saatu siirrettyä (esim. verkko- tai palvelinvian takia). Tavallisesti arviointitila lähetetään jo siinä yhteydessä
kun Solki lähettää uutta dataa rajapintaan `POST /yki/api/suoritus`. Tämän ajon tarkoitus on varmistaa tiedon
perille pääsy.

### Merkitse tutkinnosta poisjääneet YKI-ilmoittautuneet

Merkitsee ei-suoritetuiksi ne suoritukset, joiden viimeisimmän version arviointitila on `ILMOITTAUTUNUT` ja joiden
tutkintopäivästä on kulunut vähintään `kitu.yki.scheduling.merkitseEiSuoritetuiksi.paivatTutkinnosta` (oletus `14`)
päivää. Merkintä kirjoittaa uuden version, jonka arviointitila on `EI_SUORITUSTA` ja jokaisen osakokeen arvosana 12
(Ei suoritusta), samalla tavalla kuin `DELETE /yki/api/suoritus`. Suoritus ja sen aiemmat versiot säilyvät.

Epäonnistunut suoritus ei pysäytä muita, mutta ajo merkitään lopuksi epäonnistuneeksi. Se yritetään uudelleen
seuraavalla ajolla.

### Poista listatut oppijanumerot YKI-suorituksilta

Käynnistetään vain käsin (Run now). Käsittelee oppijanumerot, jotka on lisätty jonoon skriptillä
`scripts/yki_oppijanumeroiden_poisto.py`: mitätöi niillä KOSKI-järjestelmään lähetetyt opiskeluoikeudet ja poistaa
oppijanumeron jokaiselta yleisen kielitutkinnon suoritukselta. Tyhjällä jonolla ajo ei tee mitään.

Epäonnistunut suoritus ei pysäytä muita, mutta ajo merkitään lopuksi epäonnistuneeksi. Se yritetään uudelleen
seuraavalla ajolla.

## Valtionhallinnon kielitutkinnot

### Lähetä VKT-suoritukset KOSKI-palveluun

Lähettää KOSKI-järjestelmään ne valtionhallinnon kielitutkinnon suoritukset, joita ei ole aiemmin siirretty onnistuneesti.

### Poista merkityt VKT-suoritukset

Poistaa erinomaisen taitotason vkt-suorituksien osakokeet, jotka on merkitty poistettavaksi ja joiden retentioaika on täyttynyt.
Poistoaika vaihtelee ympäristöittäin.

## Kotoutumiskoulutus

### Hae kotoutumiskoulutuksen kielitaidon päättötestit

Hakee koto-koulutukset ja tallentaa ne Kielitutkintorekisteriin.

### Hae kotoutumiskoulutuksen keskeneräiset suoritukset

Hakee Koealustalta ne suoritukset, jotka ovat vielä kesken, jotta virkailija näkee ne rekisterissä
ennen kuin arviointi valmistuu. Ajetaan samalla aikataululla kuin valmiiden suoritusten haku.

Haku rajataan **kurssille ilmoittautumisen ajankohdan** perusteella: mukaan tulevat vain ne, joiden
ilmoittautuminen on korkeintaan `kitu.kotoutumiskoulutus.koealusta.keskeneraiset.enrolmentWindow`
(oletus `14d`) vanha. Tyhjä arvo hakee kaikki keskeneräiset ilman aikarajaa.

Jokaisen keskeneräisen henkilötiedot (henkilötunnus ja nimet) tarkistetaan Oppijanumerorekisteristä
samalla haulla kuin valmiin suorituksen. Jos haku epäonnistuu, virhe ratkaisuehdotuksineen näkyy
tuonnin virheissä (sarake "Valmis": ei), jotta oppilaitos ehtii korjata tiedot Koealustalle ennen
kuin testi valmistuu. Keskeneräinen tallennetaan silloinkin, mutta ilman oppijanumeroa. Henkilö,
jolta puuttuu henkilötunnus tai jokin nimistä, ohitetaan kokonaan.

Ajo **korvaa keskeneräiset kokonaan** (valmiisiin ei kosketa), joten ikkuna on samalla
keskeneräisten säilytysaika: ikkunan ulkopuolelle valunut keskeneräinen katoaa näkymästä
seuraavassa ajossa. Käsin käynnistetty ajo laskee ikkunan käynnistyshetkestä.

### Päivitä kotoutumiskoulutuksen oppijanumeroiden linkitykset

Kysyy Oppijanumerorekisteristä jokaisen rekisterissä olevan oppijanumeron nykyisen pääoppijanumeron
ja tallentaa tauluun `koto_oppijanumero_linkitys` ne, joilla se on eri kuin suoritukselle tallennettu.
Uusintasuorituksen tunnistus pitää linkitettyjä oppijanumeroita samana oppijana tämän taulun avulla,
joten Oppijanumerorekisterissä tehty henkilöiden yhdistäminen näkyy tunnistuksessa seuraavan ajon
jälkeen. Aikataulu on `kitu.kotoutumiskoulutus.scheduling.paivitaOppijanumeroLinkitykset.schedule`.

Jos Oppijanumerorekisteri ei vastaa, ajo kaatuu ja edelliset linkitykset jäävät voimaan.

### Kotoutumiskoulutuksen kielitaidon tehtäväpankin lataus

Lataa tehtäväpankin varmuuskopion S3-bucketiin, poistaa sisällöltään samat kopiot ja purkaa
kunkin kurssin uusimman version tehtäväpankin tauluihin; upotetut ääni- ja kuvatiedostot
tallennetaan erillisinä S3-objekteina.

## YKI-arvioijarekisteri

Arvioijarekisterin ylläpitoajot ovat aina olemassa. Solki-lähetysajot (`Laheta ...`)
rekisteröidään vain, jos `kitu.yki.arvioijarekisteri.integraatio.enabled=true`; muuten ne eivät
näy käyttöliittymässä lainkaan.

### Tarkista YKI-arvioijien tila oppijanumerorekisterista

Viikoittainen ajo (maanantaisin 07:00, `kitu.yki.scheduling.tarkistaMenehtyneetArvioijat.schedule`),
joka hakee oppijanumerorekisteristä yhdellä eräkutsulla jokaisen arvioijan, jolla on voimassa oleva
tai tuleva arviointikausi. Jos henkilölle on kirjattu kuolinpäivä tai hänet on passivoitu
oppijanumerorekisterissä, ajo lähettää yhden ilmoituksen Slackiin ja sähköpostiin. Ilmoituksessa on
linkki jokaisen arvioijan tietosivulle, ei henkilötietoja. Virkailija tarkistaa tilanteen ja passivoi
arviointikaudet, minkä jälkeen arvioija ei enää ole mukana tarkistuksessa. Käsittelemätön arvioija
on ilmoituksessa joka viikko. Ajo ei muuta rekisterin tietoja. Jos oppijanumerorekisteri ei vastaa
tai ilmoituksen lähetys epäonnistuu, ajo merkitään epäonnistuneeksi.

### Laheta YKI-arvioijat Solkiin

Lähettää Solkiin ne arvioijamerkinnät, joita ei ole vielä saatu siirrettyä. Ajetaan 15 minuutin
välein ja uusii vain rivit, joilla on yrityksiä jäljellä (enintään 3).

### Laheta epaonnistuneet YKI-arvioijat Solkiin

Yöllinen ajo (02:15), joka poimii kaikki lähettämättömät rivit yrityslaskurista välittämättä.

### Anonymisoi sailytysajan ylittaneet YKI-arvioijamerkinnat

Tyhjentää henkilötiedot arvioijamerkinnöiltä, joiden viimeisen arviointikauden päättymisestä on
kulunut säilytysaika (`kitu.yki.arvioijarekisteri.sailytysaika`: nolla kaikissa ympäristöissä, eli
ensimmäinen ajo kauden päättymisen jälkeen). Oppijanumero, kaudet, kielet, tasot ja päivät
säilyvät, mutta merkintä näkyy käyttöliittymässä enää vain arvioijalistan rajauksella "Näytä
anonymisoidut arvioijat", ja Solkille lähetetään poistoilmoitus. Ei koske arvioijaa, jolla on yhä
voimassa oleva tai tuleva kausi. Ajetaan öisin (04:15), untuvassa tunnin välein. Sääntö on
arvaus: OPH ei ole vielä päättänyt arvioijarekisterin säilytysajasta.

### Hae YKI-arvioijahakemukset atarusta

Hakee atarun (hakemuspalvelu) arvioijahakemukset, jotka virkailija on atarussa merkinnyt
käsitellyiksi ja joiden kielitaitovaatimuksen hän on merkinnyt täyttyväksi, **virkailijan tarkistettaviksi** (taulu
`yki_arvioijahakemus_tarkistettava`, näkymä `/yki/arvioijat/hakemukset`). Tehtävä ei luo
arvioijamerkintöjä: virkailija tarkistaa hakemuksen, korjaa kauden alkupäivän hallintopäätöksen
mukaiseksi ja syöttää ASHA-numeron, ja vasta vahvistus tallentaa arvioijan. Sama haku ajetaan myös
näkymän "Hae uudet hakemukset" -napista. Ajastettu ajo lähettää Slackiin ilmoituksen hakemuksista, jotka
tulivat tarkistettaviksi ensimmäistä kertaa; napista käynnistetty haku ei ilmoita. Vahvistettu hakemus kirjataan tauluun `yki_arvioijahakemus`,
eikä sitä haeta uudelleen; tarkistettavat, virheelliset ja henkilön yksilöintiä odottavat haetaan
joka ajolla uudelleen. Hakemus, jota ei voitu ottaa tarkistettavaksi (esim. lomakekartoitus ei tunne
vastausta tai ONR ei tunne henkilöä), kirjataan tauluun `yki_arvioijahakemus_virhe`; virheet näkyvät
näkymässä `/yki/arvioijat/hakemukset/virheet` eivätkä kaada ajoa. Ajo selvittää myös yli 10 minuuttia
sitten kesken jääneet vahvistukset: hakemus kirjataan käsitellyksi, jos arvioijan kausi löytyy
rekisteristä, ja palaa muuten tarkistettavaksi. Jos koulutettavien osoite
(`kitu.yki.arvioijarekisteri.koulutettavat.baseUrl`) on asetettu, sama tehtävä lähettää Solkiin
koulutettavina hakijat, joiden hakemus on atarussa käsittelyssä ja joiden kielitaitovaatimus täyttyy;
epäonnistunut lähetys kaataa ajon ja yritetään seuraavalla ajolla uudelleen. Yksittäisen hakemuksen odottamaton
poikkeus ei pysäytä muita, mutta ajo merkitään epäonnistuneeksi. Tehtävä on olemassa vain, kun
`kitu.ataru.service.url` on asetettu; ajastus `kitu.ataru.arvioijahakemus.schedule`. Ajo kaatuu heti
alkuun, jos ympäristön lomakekartoitus (`arvioijahakemuslomake.yml`) on puutteellinen. Tehtävän nimi
oli aiemmin "Tuo YKI-arvioijahakemukset atarusta"; V141 poisti vanhan nimen rivin.

## Läpileikkaavat

### Siivoa vanhentuneet CAS-session-kuvaukset

Poistaa `cas_client_session`-taulusta palvelulipun ja Spring Session -istunnon väliset kuvaukset,
joiden istuntoa ei enää ole. Ajetaan päivittäin klo 04:30.

### Päivitä käännökset lokalisointipalvelusta

Hakee fi/sv/en-käännökset OPH:n lokalisointiproxysta Tolgeesta ja päivittää muistinvaraisen
käännösvaraston elävän kerroksen. Repoon tallennetut lähdetekstit
(`server/src/main/resources/lokalisointi/*.json`) jäävät alle ja täyttävät ne kielet, joita proxy ei
tarjoa, joten ajo ei voi jättää käyttöliittymää tekstittömäksi. Ajo on olemassa vain ympäristöissä,
joissa `kitu.lokalisointi.namespace` on asetettu.
