package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.yki.Arviointitila
import fi.oph.kitu.yki.Suoritustulos
import fi.oph.kitu.yki.Tutkintotaso
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertAll
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import kotlin.test.assertEquals

/**
 * Suoritustulos on kirjoitettu kahdesti — Kotliniksi CSV-sarakkeelle ja SQL:ksi rajaukselle
 * ja tilastojen ryhmittelylle — joten ne on pakotettava pysymään yhtenevinä.
 */
@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiSuoritustulosSqlTest(
    @param:Autowired private val repository: YkiSuoritusRepository,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
) {
    private data class Tapaus(
        val nimi: String,
        val taso: Tutkintotaso,
        val tila: Arviointitila,
        val arvosanat: List<Int?>,
        val odotettu: Suoritustulos,
        val rakenteetJaSanasto: Int? = null,
        val yleisarvosana: Int? = null,
    )

    private val tapaukset =
        listOf(
            Tapaus("kt-alle-kolme", Tutkintotaso.KT, Arviointitila.ARVIOITU, listOf(2, 2, 1, 0), Suoritustulos.HYLATTY),
            Tapaus("yt-nelonen", Tutkintotaso.YT, Arviointitila.ARVIOITU, listOf(4, 4, 3, 4), Suoritustulos.HYLATTY),
            Tapaus("yt-vitonen", Tutkintotaso.YT, Arviointitila.ARVIOITU, listOf(5, 4, 0, 3), Suoritustulos.SUORITETTU),
            Tapaus("pt-ykkonen", Tutkintotaso.PT, Arviointitila.ARVIOITU, listOf(1, 0, 0, 0), Suoritustulos.SUORITETTU),
            Tapaus(
                "kt-kaikki",
                Tutkintotaso.KT,
                Arviointitila.TARKISTUSARVIOINTI_HYVAKSYTTY,
                listOf(3, 4, 3, 4),
                Suoritustulos.SUORITETTU,
            ),
            Tapaus("vilppi", Tutkintotaso.KT, Arviointitila.ARVIOITU, listOf(4, 11, 3, 3), Suoritustulos.VILPPI),
            Tapaus(
                "rakenteiden-vilppi",
                Tutkintotaso.KT,
                Arviointitila.ARVIOITU,
                listOf(3, 3, 3, 3),
                Suoritustulos.SUORITETTU,
                rakenteetJaSanasto = 11,
            ),
            Tapaus(
                "ei-voi-arvioida",
                Tutkintotaso.KT,
                Arviointitila.ARVIOITU,
                listOf(9, 12, 12, 12),
                Suoritustulos.HYLATTY,
            ),
            Tapaus(
                "hylatty-ja-keskeytetty",
                Tutkintotaso.KT,
                Arviointitila.ARVIOITU,
                listOf(0, 10, 12, 12),
                Suoritustulos.HYLATTY,
            ),
            Tapaus(
                "keskeytetty",
                Tutkintotaso.KT,
                Arviointitila.EI_SUORITUSTA,
                listOf(10, 12, 12, 12),
                Suoritustulos.KESKEYTETTY,
            ),
            Tapaus(
                "ei-suoritusta",
                Tutkintotaso.KT,
                Arviointitila.EI_SUORITUSTA,
                listOf(12, 12, 12, 12),
                Suoritustulos.EI_SUORITUSTA,
            ),
            Tapaus(
                "ilmoittautunut",
                Tutkintotaso.KT,
                Arviointitila.ILMOITTAUTUNUT,
                listOf(null, null, null, null),
                Suoritustulos.EI_ARVIOITU,
            ),
            Tapaus(
                "peruttu",
                Tutkintotaso.YT,
                Arviointitila.PERUTTU,
                listOf(null, null, null, null),
                Suoritustulos.EI_ARVIOITU,
            ),
            Tapaus(
                "arvioitava",
                Tutkintotaso.KT,
                Arviointitila.ARVIOITAVA,
                listOf(3, null, null, null),
                Suoritustulos.EI_ARVIOITU,
            ),
            Tapaus(
                "tarkistusarvioitava",
                Tutkintotaso.YT,
                Arviointitila.TARKISTUSARVIOITAVA,
                listOf(5, 5, 5, 4),
                Suoritustulos.SUORITETTU,
            ),
            Tapaus(
                "vain-vanhat-osakokeet",
                Tutkintotaso.KT,
                Arviointitila.ARVIOITU,
                listOf(null, null, null, null),
                Suoritustulos.EI_SUORITUSTA,
                rakenteetJaSanasto = 3,
                yleisarvosana = 3,
            ),
        )

    private fun sukunimi(tapaus: Tapaus) = "Tapaus-${tapaus.nimi}"

    @BeforeEach
    fun seed() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        repository.saveAllNewEntities(
            tapaukset.map { tapaus ->
                val (puhuminen, kirjoittaminen, tekstinYmmartaminen, puheenYmmartaminen) = tapaus.arvosanat
                generateRandomYkiSuoritusEntity().copy(
                    sukunimi = sukunimi(tapaus),
                    tutkintotaso = tapaus.taso,
                    arviointitila = tapaus.tila,
                    puhuminen = puhuminen,
                    kirjoittaminen = kirjoittaminen,
                    tekstinYmmartaminen = tekstinYmmartaminen,
                    puheenYmmartaminen = puheenYmmartaminen,
                    rakenteetJaSanasto = tapaus.rakenteetJaSanasto,
                    yleisarvosana = tapaus.yleisarvosana,
                )
            },
        )
    }

    @Test
    fun `SQL-lauseke ja laske-funktio antavat odotetun tuloksen`() {
        val sql =
            jdbcTemplate
                .query("SELECT sukunimi, ${Suoritustulos.sql()} AS tulos FROM yki_suoritus") { rs, _ ->
                    rs.getString("sukunimi") to Suoritustulos.valueOf(rs.getString("tulos"))
                }.toMap()
        val kotlin = repository.find().associate { it.sukunimi to it.suoritustulos() }

        assertAll(
            tapaukset.flatMap { tapaus ->
                listOf(
                    { assertEquals(tapaus.odotettu, sql[sukunimi(tapaus)], "SQL: ${tapaus.nimi}") },
                    { assertEquals(tapaus.odotettu, kotlin[sukunimi(tapaus)], "Kotlin: ${tapaus.nimi}") },
                )
            },
        )
    }

    @Test
    fun `rajaus ja laskuri kohdistuvat suoritustulokseen`() {
        assertAll(
            Suoritustulos.entries.flatMap { tulos ->
                val odotetut = tapaukset.filter { it.odotettu == tulos }.map { sukunimi(it) }.sorted()
                val filter = YkiSuoritusFilter(suoritustulos = listOf(tulos))
                listOf(
                    { assertEquals(odotetut, repository.find(filter).map { it.sukunimi }.sorted(), "lista $tulos") },
                    { assertEquals(odotetut.size.toLong(), repository.countSuoritukset(filter), "laskuri $tulos") },
                )
            },
        )
    }

    @Test
    fun `tilastot voi ryhmitellä suoritustuloksen mukaan`() {
        val ryhmittain =
            repository.countSuorituksetRyhmittain(ryhmittely = listOf(YkiSuoritusTilastoColumn.Suoritustulos))
        val rajattu =
            repository.countSuorituksetRyhmittain(
                filter = YkiSuoritusFilter(suoritustulos = listOf(Suoritustulos.HYLATTY, Suoritustulos.VILPPI)),
                ryhmittely = listOf(YkiSuoritusTilastoColumn.Suoritustulos),
            )

        assertAll(
            {
                assertEquals<Map<Suoritustulos?, Long>>(
                    tapaukset.groupingBy { it.odotettu }.eachCount().mapValues { it.value.toLong() },
                    ryhmittain.associate { it.suoritustulos to it.lukumaara },
                )
            },
            {
                assertEquals(
                    mapOf<Suoritustulos?, Long>(Suoritustulos.HYLATTY to 4L, Suoritustulos.VILPPI to 1L),
                    rajattu.associate { it.suoritustulos to it.lukumaara },
                )
            },
            {
                assertEquals(
                    listOf<Suoritustulos?>(null),
                    repository.countSuorituksetRyhmittain(ryhmittely = emptyList()).map { it.suoritustulos },
                    "ryhmittelemätön suoritustulos on tyhjä",
                )
            },
        )
    }
}
