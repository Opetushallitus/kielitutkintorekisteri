package fi.oph.kitu.dev.mockdata

import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import fi.oph.kitu.yki.arvioijat.Arviointikausi
import fi.oph.kitu.yki.arvioijat.Kausioikeus
import fi.oph.kitu.yki.arvioijat.UusiKausi
import fi.oph.kitu.yki.arvioijat.YkiArvioijaEntity
import java.time.LocalDate

fun generateRandomYkiArvioija(): Pair<YkiArvioijaEntity, UusiKausi> {
    val randomTeacher = generateRandomPerson()

    // Tila lasketaan kaudesta, joten alkupaiva arvotaan menneisyyden ja tulevaisuuden valilta,
    // jotta dev-datassa esiintyvat kaikki kolme tilaa.
    val kaudenAlkupaiva =
        getRandomLocalDate(
            LocalDate.now().minusYears(Arviointikausi.KAUDEN_PITUUS_VUOSINA + 1),
            LocalDate.now().plusMonths(6),
        )

    val arvioija =
        YkiArvioijaEntity(
            id = null,
            arvioijaOid = randomTeacher.oppijanumero,
            henkilotunnus = randomTeacher.hetu,
            sukunimi = randomTeacher.sukunimi,
            etunimet = randomTeacher.etunimet,
            sahkopostiosoite = randomTeacher.email,
            katuosoite = randomTeacher.katuosoite,
            postinumero = randomTeacher.postinumero,
            postitoimipaikka = randomTeacher.postitoimipaikka,
        )
    val kausi =
        UusiKausi(
            alkupaiva = kaudenAlkupaiva,
            paattymispaiva = Arviointikausi.paattymispaiva(kaudenAlkupaiva),
            oikeudet =
                listOf(
                    Kausioikeus(
                        kieli = Tutkintokieli.entries.filterNot { it.isLegacy() }.random(),
                        tasot = List(Tutkintotaso.entries.size) { Tutkintotaso.entries.random() }.toSet(),
                    ),
                ),
            ashaNumero = null,
        )
    return arvioija to kausi
}
