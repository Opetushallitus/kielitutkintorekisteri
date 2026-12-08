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
7. [Operations: hälytykset, päivitykset ja jatkuva ylläpito](./operations.md) — mistä viat ja
   virheet näkee, miten hälytyksiin reagoidaan ja miten päivitykset kulkevat

## Tutoriaalin rakenne

Kaikki tutoriaalit noudattavat samaa runkoa, joka etenee toimialasta tekniikkaan ja tekniikasta
ylläpitoon:

1. **Mikä tämä on ja kuka tekee mitä** — toimiala ja osapuolet
2. **Sanasto** — termit, joita koodissa ja keskusteluissa käytetään
3. **Elinkaari** — mitä tiedolle tapahtuu alusta loppuun
4. **Tekninen yleiskuva** — paketit, taulut, rajapinnat, eräajot, käyttöoikeudet
5. **Ansat ja päätökset** — mitä ei saa rikkoa ja miksi
6. **Ylläpito** — mistä näkee mitä tapahtuu, tavalliset tukipyynnöt ja käsin tehtävät toimet
7. **Kokeile itse** — paikallinen ajo ja demo
8. **Lisälukemista** — muu dokumentaatio ja testit, joista näkee toiminnan esimerkkeinä

Sessiossa käydään läpi osiot 1–7. Koodin yksityiskohtiin, kuten luokasta luokkaan eteneviin
polkuihin, ei sessiossa ehditä, joten ne jäävät koodin ja testien luettaviksi.

Jokaisen tutoriaalin alussa on päivä, jolloin sitä on viimeksi päivitetty. Sivu kuvaa
Kielitutkintorekisterin tilaa tuona päivänä, joten sitä uudemmat muutokset on tarkistettava
koodista.

Luokat ja metodit mainitaan nimellä ilman rivinumeroita, ja paketit suhteessa hakemistoon
`server/src/main/kotlin/fi/oph/kitu/`.

## Muu dokumentaatio

- [Tekninen dokumentaatio](../technical/) — arkkitehtuuri, koodikonventiot, integraatiot, ylläpito
- [Eräajot](../db-scheduler)
- [Ulkoiset rajapintakuvaukset](https://virkailija.testiopintopolku.fi/kielitutkinnot/api-docs)
