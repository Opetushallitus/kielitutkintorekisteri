package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.i18n.LocalizedString
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo

enum class Menehtymishavainto {
    KUOLLUT,
    PASSIVOITU,
    ;

    val varoitus: LocalizedString
        get() =
            when (this) {
                KUOLLUT -> UiText.Yki.Arvioija.onrKuollut
                PASSIVOITU -> UiText.Yki.Arvioija.onrPassivoitu
            }

    companion object {
        fun of(henkilo: OppijanumerorekisteriHenkilo): Menehtymishavainto? =
            when {
                henkilo.kuolinpaiva != null -> KUOLLUT
                henkilo.passivoitu == true -> PASSIVOITU
                else -> null
            }
    }
}

data class ArvioijanOnrTila(
    val turvakielto: Turvakieltotieto,
    val menehtymishavainto: Menehtymishavainto?,
)
