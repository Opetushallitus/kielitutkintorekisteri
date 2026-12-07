package fi.oph.kitu.ilmoitukset

import fi.oph.kitu.util.defaultObjectMapper

data class Ilmoitus(
    val otsikko: String,
    val rivit: List<String>,
    val kuvake: String = "⚠️",
    val sahkopostiin: Boolean = true,
) {
    fun slackViesti(): String =
        defaultObjectMapper.writeValueAsString(
            mapOf(
                "version" to "1.0",
                "source" to "custom",
                "content" to
                    mapOf(
                        "textType" to "client-markdown",
                        "title" to "$kuvake $otsikko",
                        "description" to rivit.joinToString("\n"),
                    ),
            ),
        )

    fun sahkopostinOtsikko(): String =
        if (otsikko.length > SNS_OTSIKON_MAKSIMIPITUUS) {
            otsikko.take(SNS_OTSIKON_MAKSIMIPITUUS - 1) + "…"
        } else {
            otsikko
        }

    fun sahkopostinTeksti(): String = (listOf(otsikko, "") + rivit).joinToString("\n").trimEnd() + "\n"

    companion object {
        const val SNS_OTSIKON_MAKSIMIPITUUS = 99
    }
}
