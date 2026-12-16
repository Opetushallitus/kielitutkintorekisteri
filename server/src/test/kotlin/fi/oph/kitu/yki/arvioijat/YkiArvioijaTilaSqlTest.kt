package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.yki.Tutkintotaso
import fi.oph.kitu.yki.arvioijat.Rekisterointitila
import fi.oph.kitu.yki.arvioijat.YkiArvioijaParams
import fi.oph.kitu.yki.arvioijat.YkiArvioijaRepository
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Laskentasaanto on kirjoitettu kahdesti — Kotliniksi ja SQL:ksi — joten ne on pakotettava
 * pysymaan yhtenevina. Tama on ainoa testi joka vartioi sita.
 */
@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiArvioijaTilaSqlTest(
    @param:Autowired private val repository: YkiArvioijaRepository,
) {
    private val tanaan = LocalDate.of(2026, 6, 1)

    private val tapaukset =
        listOf(
            LocalDate.of(2021, 1, 1) to tanaan.minusDays(1),
            LocalDate.of(2021, 1, 1) to tanaan,
            LocalDate.of(2021, 1, 1) to tanaan.plusYears(5),
            tanaan.plusDays(1) to tanaan.plusYears(5),
            tanaan to tanaan.plusYears(5),
            LocalDate.of(2021, 1, 1) to null,
            tanaan.plusDays(1) to null,
            tanaan.plusDays(10) to tanaan.minusDays(1),
        )

    @BeforeEach
    fun seed() {
        repository.deleteAll()
        tapaukset.forEachIndexed { i, (alku, loppu) ->
            repository.tallenna(testiarvioija(i, alku, loppu))
        }
    }

    @Test
    fun `SQL-lauseke ja laske-funktio antavat saman tilan`() {
        val rivit =
            repository
                .findForListView(YkiArvioijaParams(limit = tapaukset.size), tanaan)
                .associateBy { it.sukunimi }

        assertEquals(tapaukset.size, rivit.size, "jokaisen tapauksen on paadyttava listalle")

        tapaukset.forEachIndexed { i, (alku, loppu) ->
            assertEquals(
                Rekisterointitila.laske(alku, loppu, tanaan),
                rivit.getValue(sukunimi(i)).tila,
                "tapaus $i: alku=$alku loppu=$loppu",
            )
        }
    }

    @Test
    fun `suodatin ja laskuri kohdistuvat laskettuun tilaan`() {
        Rekisterointitila.entries.forEach { tila ->
            val odotetut =
                tapaukset
                    .mapIndexedNotNull { i, (alku, loppu) ->
                        sukunimi(i).takeIf { Rekisterointitila.laske(alku, loppu, tanaan) == tila }
                    }.sorted()

            assertEquals(
                odotetut,
                repository
                    .findForListView(YkiArvioijaParams(tila = listOf(tila), limit = tapaukset.size), tanaan)
                    .mapNotNull { it.sukunimi }
                    .sorted(),
                "suodatin $tila",
            )
            assertEquals(
                odotetut.size,
                repository.countForListView(YkiArvioijaParams(tila = listOf(tila)), tanaan),
                "laskuri $tila",
            )
        }
    }

    private fun sukunimi(i: Int) = "Tapaus-$i"

    private fun testiarvioija(
        i: Int,
        alku: LocalDate,
        loppu: LocalDate?,
    ) = arvioija(
        oid = arvioijaOid(i),
        sukunimi = sukunimi(i),
        sahkopostiosoite = null,
        oikeudet =
            listOf(
                arviointioikeus(
                    tasot = setOf(Tutkintotaso.PT),
                    kaudenAlkupaiva = alku,
                    kaudenPaattymispaiva = loppu,
                ),
            ),
    )
}
