package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import java.time.LocalDate

data class YkiArvioija(
    val arvioijaOid: Oid,
    val henkilotunnus: String? = null,
    val sukunimi: String,
    val etunimet: String,
    val sahkopostiosoite: String? = null,
    val katuosoite: String,
    val postinumero: String,
    val postitoimipaikka: String,
    val ensimmainenRekisterointipaiva: LocalDate,
    val arviointioikeudet: List<YkiArviointioikeus>,
) {
    fun toEntity(): YkiArvioijaEntity =
        YkiArvioijaEntity(
            id = null,
            arvioijaOid = arvioijaOid,
            henkilotunnus = henkilotunnus,
            sukunimi = sukunimi,
            etunimet = etunimet,
            sahkopostiosoite = sahkopostiosoite,
            katuosoite = katuosoite,
            postinumero = postinumero,
            postitoimipaikka = postitoimipaikka,
        )
}

data class YkiArviointioikeus(
    val kieli: Tutkintokieli,
    val tasot: Set<Tutkintotaso>,
    val tila: YkiArvioijaTila,
    val kaudenAlkupaiva: LocalDate?,
    val kaudenPaattymispaiva: LocalDate?,
    val jatkorekisterointi: Boolean = false,
)
