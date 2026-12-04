package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import java.time.LocalDate

val OLETUSKAUDEN_ALKU: LocalDate = LocalDate.of(2021, 1, 1)
val OLETUSKAUDEN_LOPPU: LocalDate = LocalDate.of(2026, 1, 1)

/** Testien vakiopaiva: sama kuin kellon kiinnittavien testien 1.6.2026. */
val TESTIPAIVA: LocalDate = LocalDate.of(2026, 6, 1)

fun arvioijaOid(i: Int): Oid = Oid.parse("1.2.246.562.24.1000000000$i").getOrThrow()

/** Yhden kielen arviointioikeus kausineen. [tila] ja puuttuva alkupaiva ovat vain Solkin lahetyksessa. */
data class Testioikeus(
    val kieli: Tutkintokieli,
    val tasot: Set<Tutkintotaso>,
    val tila: YkiArvioijaTila?,
    val kaudenAlkupaiva: LocalDate?,
    val kaudenPaattymispaiva: LocalDate?,
    val ensimmainenRekisterointipaiva: LocalDate,
    val ashaNumero: String?,
)

data class Testiarvioija(
    val tiedot: YkiArvioijaEntity,
    val oikeudet: List<Testioikeus>,
)

fun arviointioikeus(
    kieli: Tutkintokieli = Tutkintokieli.FIN,
    tasot: Set<Tutkintotaso> = setOf(Tutkintotaso.PT, Tutkintotaso.KT),
    tila: YkiArvioijaTila? = null,
    kaudenAlkupaiva: LocalDate? = OLETUSKAUDEN_ALKU,
    kaudenPaattymispaiva: LocalDate? = OLETUSKAUDEN_LOPPU,
    ensimmainenRekisterointipaiva: LocalDate = kaudenAlkupaiva ?: OLETUSKAUDEN_ALKU,
    ashaNumero: String? = null,
) = Testioikeus(
    kieli = kieli,
    tasot = tasot,
    tila = tila,
    kaudenAlkupaiva = kaudenAlkupaiva,
    kaudenPaattymispaiva = kaudenPaattymispaiva,
    ensimmainenRekisterointipaiva = ensimmainenRekisterointipaiva,
    ashaNumero = ashaNumero,
)

fun arvioija(
    oid: Oid = arvioijaOid(1),
    sukunimi: String = "Testi-Testi",
    etunimet: String = "Testi",
    henkilotunnus: String? = null,
    sahkopostiosoite: String? = "testi@testi.fi",
    katuosoite: String = "Testikuja 5",
    postinumero: String = "40100",
    postitoimipaikka: String = "Testilä",
    oikeudet: List<Testioikeus> = listOf(arviointioikeus()),
) = Testiarvioija(
    tiedot =
        YkiArvioijaEntity(
            id = null,
            arvioijaOid = oid,
            henkilotunnus = henkilotunnus,
            sukunimi = sukunimi,
            etunimet = etunimet,
            sahkopostiosoite = sahkopostiosoite,
            katuosoite = katuosoite,
            postinumero = postinumero,
            postitoimipaikka = postitoimipaikka,
        ),
    oikeudet = oikeudet,
)

/**
 * Tallentaa arvioijan ja hanen kautensa samoja reitteja kuin sovellus: virkailijan tallennuksena
 * yhden kauden jokaista paivaparia kohden tai Solkin lahetyksena.
 */
fun YkiArvioijaRepository.tallenna(
    arvioija: Testiarvioija,
    tekija: Oid? = null,
    lahde: Tallennuslahde = Tallennuslahde.KITU,
    tanaan: LocalDate = TESTIPAIVA,
): Int {
    if (lahde == Tallennuslahde.SOLKI) {
        return tallennaSolkinLahetys(arvioija.solkinLahetyksena(), tanaan)
    }
    if (arvioija.oikeudet.isEmpty()) return tallenna(arvioija.tiedot, tekija)

    return arvioija.oikeudet
        .groupBy { it.kaudenAlkupaiva!! to it.kaudenPaattymispaiva }
        .map { (paivat, oikeudet) ->
            tallennaArvioijaJaKausi(
                arvioija.tiedot,
                UusiKausi(
                    alkupaiva = paivat.first,
                    paattymispaiva = paivat.second,
                    oikeudet = oikeudet.map { Kausioikeus(it.kieli, it.tasot) },
                    ashaNumero = oikeudet.firstNotNullOfOrNull { it.ashaNumero },
                ),
                tanaan,
                tekija,
            )
        }.last()
}

fun Testiarvioija.solkinLahetyksena(): YkiArvioija =
    YkiArvioija(
        arvioijaOid = tiedot.arvioijaOid,
        henkilotunnus = tiedot.henkilotunnus,
        sukunimi = tiedot.sukunimi,
        etunimet = tiedot.etunimet,
        sahkopostiosoite = tiedot.sahkopostiosoite,
        katuosoite = tiedot.katuosoite,
        postinumero = tiedot.postinumero,
        postitoimipaikka = tiedot.postitoimipaikka,
        ensimmainenRekisterointipaiva =
            oikeudet.minOfOrNull { it.ensimmainenRekisterointipaiva } ?: OLETUSKAUDEN_ALKU,
        arviointioikeudet =
            oikeudet.map {
                YkiArviointioikeus(
                    kieli = it.kieli,
                    tasot = it.tasot,
                    tila = it.tila ?: YkiArvioijaTila.AKTIIVINEN,
                    kaudenAlkupaiva = it.kaudenAlkupaiva,
                    kaudenPaattymispaiva = it.kaudenPaattymispaiva,
                )
            },
    )
