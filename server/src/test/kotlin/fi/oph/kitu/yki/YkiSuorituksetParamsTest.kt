package fi.oph.kitu.yki

import fi.oph.kitu.html.table.rajaustenPoistoHref
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.jdbc.SortDirection
import fi.oph.kitu.yki.suoritukset.YkiSuoritusAikaryhmittely
import fi.oph.kitu.yki.suoritukset.YkiSuoritusColumn
import fi.oph.kitu.yki.suoritukset.YkiSuoritusTilastoColumn
import org.junit.jupiter.api.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class YkiSuorituksetParamsTest {
    @Test
    fun `oletuksena ryhmitellään tutkintopäivällä ja kaikilla muilla sarakkeilla eikä ryhmittelyä viedä urliin`() {
        val params = YkiSuorituksetParams()

        assertEquals(YkiSuoritusTilastoColumn.oletusryhmittely, params.valittuRyhmittely())
        assertNull(params.toMap()["aikaryhmittely"])
        assertNull(params.toMap()["ryhmittely"])
        assertEquals(
            YkiSuoritusTilastoColumn.oletusryhmittely,
            YkiSuorituksetParams(
                aikaryhmittely = YkiSuoritusAikaryhmittely.Tutkintopaiva,
                ryhmittely = YkiSuoritusTilastoColumn.oletusMuutRyhmittelyt,
            ).valittuRyhmittely(),
        )
    }

    @Test
    fun `suoritustulos ryhmitellään vain valittaessa ja valinta viedään urliin`() {
        assertFalse(YkiSuoritusTilastoColumn.Suoritustulos in YkiSuorituksetParams().valittuRyhmittely())
        assertTrue(YkiSuoritusTilastoColumn.Suoritustulos in YkiSuoritusTilastoColumn.muutRyhmittelyt)

        val params =
            YkiSuorituksetParams(
                aikaryhmittely = YkiSuoritusAikaryhmittely.Tutkintopaiva,
                ryhmittely = YkiSuoritusTilastoColumn.muutRyhmittelyt,
            )

        assertEquals(
            YkiSuoritusTilastoColumn.oletusryhmittely + YkiSuoritusTilastoColumn.Suoritustulos,
            params.valittuRyhmittely(),
        )
        assertEquals("tutkintokieli,tutkintotaso,arviointitila,suoritustulos", params.toMap()["ryhmittely"])
        assertContains(params.tilastoCsvFileName(), "suoritustulos")
    }

    @Test
    fun `pelkkä ryhmittely ilman aikaryhmittelyä ryhmitellään myös tutkintopäivällä`() {
        val params =
            YkiSuorituksetParams(
                ryhmittely = listOf(YkiSuoritusTilastoColumn.Arviointitila, YkiSuoritusTilastoColumn.Tutkintokieli),
            )

        assertEquals(
            listOf(
                YkiSuoritusTilastoColumn.Tutkintopaiva,
                YkiSuoritusTilastoColumn.Tutkintokieli,
                YkiSuoritusTilastoColumn.Arviointitila,
            ),
            params.valittuRyhmittely(),
        )
        assertEquals("Tutkintopaiva", params.toMap()["aikaryhmittely"])
        assertEquals("tutkintokieli,arviointitila", params.toMap()["ryhmittely"])
    }

    @Test
    fun `aikasarakkeet ja lukumäärä eivät kelpaa muiksi ryhmittelyiksi`() {
        assertEquals(
            listOf(YkiSuoritusTilastoColumn.Tutkintokieli),
            YkiSuorituksetParams(
                aikaryhmittely = YkiSuoritusAikaryhmittely.Ei,
                ryhmittely =
                    listOf(
                        YkiSuoritusTilastoColumn.Tutkintovuosi,
                        YkiSuoritusTilastoColumn.Tutkintopaiva,
                        YkiSuoritusTilastoColumn.Lukumaara,
                        YkiSuoritusTilastoColumn.Tutkintokieli,
                    ),
            ).valittuRyhmittely(),
        )
    }

    @Test
    fun `pelkkä tutkintovuosi ryhmitellään vain vuosittain`() {
        val params = YkiSuorituksetParams(aikaryhmittely = YkiSuoritusAikaryhmittely.Tutkintovuosi)

        assertEquals(listOf(YkiSuoritusTilastoColumn.Tutkintovuosi), params.valittuRyhmittely())
        assertEquals("Tutkintovuosi", params.toMap()["aikaryhmittely"])
        assertNull(params.toMap()["ryhmittely"])
        assertEquals(YkiSuoritusTilastoColumn.Tutkintovuosi to SortDirection.DESC, params.tilastoJarjestys())
        assertTrue(params.tilastoCsvFileName().contains("ryhmittely_tutkintovuosi"))
    }

    @Test
    fun `ilman ryhmittelyä lasketaan kaikki yhteen ja lajitellaan lukumäärällä`() {
        val params = YkiSuorituksetParams(aikaryhmittely = YkiSuoritusAikaryhmittely.Ei, ryhmittely = emptyList())

        assertEquals(emptyList(), params.valittuRyhmittely())
        assertEquals("Ei", params.toMap()["aikaryhmittely"])
        assertNull(params.toMap()["ryhmittely"])
        assertEquals(YkiSuoritusTilastoColumn.Lukumaara to SortDirection.DESC, params.tilastoJarjestys())
        assertTrue(params.tilastoCsvFileName().contains("ryhmittely_ei"))
    }

    @Test
    fun `lajittelu palaa ensimmäiseen ryhmittelysarakkeeseen jos lajittelusarake ei ole ryhmittelyssä`() {
        val params =
            YkiSuorituksetParams(
                aikaryhmittely = YkiSuoritusAikaryhmittely.Ei,
                ryhmittely = listOf(YkiSuoritusTilastoColumn.Tutkintokieli),
                tilastoSortColumn = YkiSuoritusTilastoColumn.Tutkintopaiva,
                tilastoSortDirection = SortDirection.DESC,
            )

        assertEquals(YkiSuoritusTilastoColumn.Tutkintokieli to SortDirection.ASC, params.tilastoJarjestys())
        assertEquals(
            YkiSuoritusTilastoColumn.Lukumaara to SortDirection.DESC,
            params.copy(tilastoSortColumn = YkiSuoritusTilastoColumn.Lukumaara).tilastoJarjestys(),
        )
    }

    @Test
    fun `rajauskuvaus ja CSV-tiedostonimi sisältävät arviointitilan`() {
        val params = YkiSuorituksetParams(arviointitila = listOf(Arviointitila.TARKISTUSARVIOITU))

        assertContains(
            params.filterDescriptions(),
            "${UiText.Yki.Sarake.arviointitila}: ${Arviointitila.TARKISTUSARVIOITU.viewText}",
        )
        assertContains(params.csvFileName(), "TARKISTUSARVIOITU")
        assertContains(params.tilastoCsvFileName(), "TARKISTUSARVIOITU")
    }

    @Test
    fun `suoritustulosrajaus viedään urliin, rajauskuvaukseen ja CSV-tiedostonimeen`() {
        val params = YkiSuorituksetParams(suoritustulos = listOf(Suoritustulos.VILPPI, Suoritustulos.HYLATTY))

        assertEquals("HYLATTY,VILPPI", params.toMap()["suoritustulos"])
        assertEquals(listOf(Suoritustulos.VILPPI, Suoritustulos.HYLATTY), params.toFilter().suoritustulos)
        assertContains(
            params.filterDescriptions(),
            "${UiText.Yki.Sarake.suoritustulos}: ${Suoritustulos.HYLATTY.viewText}, ${Suoritustulos.VILPPI.viewText}",
        )
        assertContains(params.csvFileName(), "HYLATTY-VILPPI")
        assertContains(params.tilastoCsvFileName(), "HYLATTY-VILPPI")
        assertTrue(params.onRajattu())
    }

    @Test
    fun `usean arvon valinta viedään urliin koodeina ja kuvataan valikon niminä`() {
        val params =
            YkiSuorituksetParams(
                tutkintokieli = listOf(Tutkintokieli.SWE, Tutkintokieli.FIN),
                tutkintotaso = listOf(Tutkintotaso.YT, Tutkintotaso.PT),
                arviointitila = listOf(Arviointitila.ARVIOITU, Arviointitila.ARVIOITAVA),
            )

        assertEquals("FIN,SWE", params.toMap()["tutkintokieli"])
        assertEquals("ARVIOITAVA,ARVIOITU", params.toMap()["arviointitila"])
        assertContains(
            params.filterDescriptions(),
            "${UiText.Yki.Sarake.tutkintokieli}: ${UiText.Yki.Kieli.suomi}, ${UiText.Yki.Kieli.ruotsi}",
        )
        assertContains(
            params.filterDescriptions(),
            "${UiText.Yki.Sarake.tutkintotaso}: ${UiText.Yki.Taso.perustaso}, ${UiText.Yki.Taso.ylinTaso}",
        )
        assertContains(params.csvFileName(), "_FIN-SWE_PT-YT_")
    }

    @Test
    fun `oletusnäkymä ei ole rajattu vaikka järjestys sivu ja ryhmittely poikkeavat oletuksesta`() {
        assertFalse(YkiSuorituksetParams().onRajattu())
        assertFalse(
            YkiSuorituksetParams(
                page = 3,
                sortColumn = YkiSuoritusColumn.Sukunimi,
                sortDirection = SortDirection.ASC,
                recallSearch = true,
                aikaryhmittely = YkiSuoritusAikaryhmittely.Tutkintovuosi,
                ryhmittely = listOf(YkiSuoritusTilastoColumn.Tutkintokieli),
            ).onRajattu(),
        )
    }

    @Test
    fun `rajaus haku ja näyttövalinta tekevät näkymästä rajatun`() {
        assertTrue(YkiSuorituksetParams(tutkintokieli = listOf(Tutkintokieli.FIN)).onRajattu())
        assertTrue(YkiSuorituksetParams(search = "virtanen").onRajattu())
        assertTrue(YkiSuorituksetParams(versionHistory = true).onRajattu())
        assertTrue(YkiSuorituksetParams(piilotaHenkilotiedot = true).onRajattu())
        assertFalse(YkiSuorituksetParams(search = "  ").onRajattu())
    }

    @Test
    fun `rajausten poisto säilyttää järjestyksen ja ryhmittelyn mutta ei hakua eikä rajauksia`() {
        val params =
            YkiSuorituksetParams(
                page = 3,
                search = "virtanen",
                tutkintokieli = listOf(Tutkintokieli.FIN),
                sortColumn = YkiSuoritusColumn.Sukunimi,
                sortDirection = SortDirection.ASC,
                aikaryhmittely = YkiSuoritusAikaryhmittely.Tutkintovuosi,
                ryhmittely = listOf(YkiSuoritusTilastoColumn.Tutkintokieli),
            )

        assertEquals(
            "?sortColumn=${YkiSuoritusColumn.Sukunimi.urlParam}&sortDirection=ASC" +
                "&aikaryhmittely=Tutkintovuosi&ryhmittely=${YkiSuoritusTilastoColumn.Tutkintokieli.urlParam}",
            rajaustenPoistoHref(params.onRajattu(), params.ilmanRajauksia().toMap()),
        )
        assertNull(rajaustenPoistoHref(false, params.ilmanRajauksia().toMap()))
    }
}
