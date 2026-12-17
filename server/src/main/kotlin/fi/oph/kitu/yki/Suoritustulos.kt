package fi.oph.kitu.yki

import fi.oph.kitu.html.DisplayEnum
import fi.oph.kitu.i18n.UiText

enum class Suoritustulos : DisplayEnum {
    SUORITETTU,
    HYLATTY,
    KESKEYTETTY,
    VILPPI,
    EI_SUORITUSTA,
    EI_ARVIOITU,
    ;

    val viewText: String
        get() =
            when (this) {
                SUORITETTU -> UiText.Yki.Suoritustulos.suoritettu
                HYLATTY -> UiText.Yki.Suoritustulos.hylatty
                KESKEYTETTY -> UiText.Yki.Suoritustulos.keskeytetty
                VILPPI -> UiText.Yki.Suoritustulos.vilppi
                EI_SUORITUSTA -> UiText.Yki.Suoritustulos.eiSuoritusta
                EI_ARVIOITU -> UiText.Yki.Suoritustulos.eiArvioitu
            }.toString()

    override fun displayText(): String = viewText

    companion object {
        private const val EI_VOI_ARVIOIDA = 9
        private const val KESKEYTETTY_ARVOSANA = 10
        private const val VILPPI_ARVOSANA = 11
        private const val KORKEIN_ARVOSANA = 6

        val arvioimattomat = listOf(Arviointitila.ILMOITTAUTUNUT, Arviointitila.PERUTTU, Arviointitila.ARVIOITAVA)

        val osakokeet = listOf(TutkinnonOsa.PU, TutkinnonOsa.KI, TutkinnonOsa.TY, TutkinnonOsa.PY)

        fun hyvaksytynRaja(taso: Tutkintotaso): Int =
            when (taso) {
                Tutkintotaso.PT -> 1
                Tutkintotaso.KT -> 3
                Tutkintotaso.YT -> 5
            }

        fun laske(
            arviointitila: Arviointitila,
            tutkintotaso: Tutkintotaso,
            arvosanat: List<Int?>,
        ): Suoritustulos {
            val annetut = arvosanat.filterNotNull()
            val raja = hyvaksytynRaja(tutkintotaso)
            return when {
                arviointitila in arvioimattomat -> EI_ARVIOITU
                annetut.any { it == VILPPI_ARVOSANA } -> VILPPI
                annetut.any { it in raja..KORKEIN_ARVOSANA } -> SUORITETTU
                annetut.any { it in 0..KORKEIN_ARVOSANA || it == EI_VOI_ARVIOIDA } -> HYLATTY
                annetut.any { it == KESKEYTETTY_ARVOSANA } -> KESKEYTETTY
                else -> EI_SUORITUSTA
            }
        }

        fun sql(): String {
            val raja = Tutkintotaso.entries.joinToString(" ") { "WHEN '${it.name}' THEN ${hyvaksytynRaja(it)}" }
            return """
                (SELECT
                    CASE
                        -- Ehto 0: ilmoittautuneet, perutut ja arvioitavana olevat eivät ole vielä arvioituja
                        WHEN yki_suoritus.arviointitila IN (${arvioimattomat.joinToString { "'${it.name}'" }})
                            THEN '${EI_ARVIOITU.name}'
                        -- Ehto 1: yksi vilppi hylkää koko suorituksen
                        WHEN bool_or(osakoe.arvosana = $VILPPI_ARVOSANA) THEN '${VILPPI.name}'
                        -- Ehto 2: vähintään yksi osakoe on hyväksytty tutkintotason rajalla
                        WHEN bool_or(osakoe.arvosana BETWEEN (CASE yki_suoritus.tutkintotaso $raja END) AND $KORKEIN_ARVOSANA)
                            THEN '${SUORITETTU.name}'
                        -- Ehto 3: vähintään yksi osakoe on arvioitu (myös "Ei voi arvioida"), mutta mikään ei ole hyväksytty
                        WHEN bool_or(osakoe.arvosana BETWEEN 0 AND $KORKEIN_ARVOSANA OR osakoe.arvosana = $EI_VOI_ARVIOIDA)
                            THEN '${HYLATTY.name}'
                        -- Ehto 4: yhtään osakoetta ei ole arvioitu, ja vähintään yksi on keskeytetty
                        WHEN bool_or(osakoe.arvosana = $KESKEYTETTY_ARVOSANA) THEN '${KESKEYTETTY.name}'
                        -- Ehto 5: muut, eli kaikissa osakokeissa on "Ei suoritusta" tai nykyisiä osakokeita ei ole
                        ELSE '${EI_SUORITUSTA.name}'
                    END
                FROM yki_osakoe AS osakoe
                WHERE osakoe.suoritus_id = yki_suoritus.id
                    AND osakoe.tyyppi IN (${osakokeet.joinToString { "'${it.name}'" }}))
                """.trimIndent()
        }
    }
}
