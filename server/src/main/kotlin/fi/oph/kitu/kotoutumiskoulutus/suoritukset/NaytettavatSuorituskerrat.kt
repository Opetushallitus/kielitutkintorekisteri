package fi.oph.kitu.kotoutumiskoulutus.suoritukset

import fi.oph.kitu.html.table.Nimetty
import fi.oph.kitu.i18n.LocalizedString
import fi.oph.kitu.i18n.UiText

enum class NaytettavatSuorituskerrat : Nimetty {
    KAIKKI,
    VIIMEISIMMAT,
    ;

    override val nimi: LocalizedString
        get() =
            when (this) {
                KAIKKI -> UiText.Filter.kaikki
                VIIMEISIMMAT -> UiText.Filter.viimeisinSuorituskerta
            }
}
