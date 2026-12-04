package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.html.table.Nimetty
import fi.oph.kitu.i18n.LocalizedString
import fi.oph.kitu.i18n.UiText
import java.time.LocalDate

/**
 * Arviointioikeuden tila laskettuna arviointikauden paivista. Jarjestys vastaa [sql]:n
 * palauttamaa tekstijarjestysta, jotta listanakyman lajittelu on sama molemmissa.
 */
enum class Rekisterointitila : Nimetty {
    AKTIIVINEN,
    PASSIVOITU,
    TULEVAISUUDESSA,
    ;

    override val nimi: LocalizedString
        get() =
            when (this) {
                AKTIIVINEN -> UiText.Yki.ArvioijaTila.aktiivinen
                PASSIVOITU -> UiText.Yki.ArvioijaTila.passivoitu
                TULEVAISUUDESSA -> UiText.Yki.ArvioijaTila.tulevaisuudessa
            }

    companion object {
        fun laske(
            kaudenAlkupaiva: LocalDate?,
            kaudenPaattymispaiva: LocalDate?,
            tanaan: LocalDate,
        ): Rekisterointitila =
            when {
                kaudenPaattymispaiva != null && kaudenPaattymispaiva < tanaan -> PASSIVOITU
                kaudenAlkupaiva != null && kaudenAlkupaiva > tanaan -> TULEVAISUUDESSA
                else -> AKTIIVINEN
            }

        fun laske(
            kausi: YkiArviointikausiEntity,
            tanaan: LocalDate,
        ): Rekisterointitila = laske(kausi.alkupaiva, kausi.paattymispaiva, tanaan)

        /**
         * [laske] SQL:na annetuille paivasarakkeille. Paiva sidotaan parametrina `:tanaan`, koska
         * CURRENT_DATE on kannan aikavyohykkeessa eika kiinnitetty testikello ohjaa sita.
         */
        fun sql(
            alkupaiva: String,
            paattymispaiva: String,
        ): String =
            """
            CASE
                WHEN $paattymispaiva IS NOT NULL AND $paattymispaiva < :tanaan THEN 'PASSIVOITU'
                WHEN $alkupaiva IS NOT NULL AND $alkupaiva > :tanaan THEN 'TULEVAISUUDESSA'
                ELSE 'AKTIIVINEN'
            END
            """.trimIndent()
    }
}
