package fi.oph.kitu.yki.arvioijat

import java.time.Duration
import java.time.Instant
import java.time.Period
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class SailytysaikaTest {
    @Test
    fun `vuodet ovat kalenterivuosia Suomen aikaa`() {
        val sailytysaika = Sailytysaika.parse("5y")

        assertEquals(Sailytysaika.Jakso(Period.ofYears(5)), sailytysaika)
        assertEquals(
            Instant.parse("2021-06-01T09:00:00Z"),
            sailytysaika.raja(Instant.parse("2026-06-01T09:00:00Z")),
        )
        assertEquals(
            Instant.parse("2023-02-28T10:00:00Z"),
            sailytysaika.raja(Instant.parse("2028-02-29T10:00:00Z")),
            "karkauspaivasta taaksepain osutaan helmikuun viimeiseen",
        )
    }

    @Test
    fun `tunnit ja paivat ovat kestoja`() {
        assertEquals(Sailytysaika.Kesto(Duration.ofHours(1)), Sailytysaika.parse("1h"))
        assertEquals(Sailytysaika.Kesto(Duration.ofDays(14)), Sailytysaika.parse("14d"))
        assertEquals(
            Instant.parse("2026-06-01T08:00:00Z"),
            Sailytysaika.parse("1h").raja(Instant.parse("2026-06-01T09:00:00Z")),
        )
    }

    @Test
    fun `nolla sailytysaika rajaa nykyhetkeen`() {
        val nyt = Instant.parse("2026-06-01T09:00:00Z")

        assertEquals(nyt, Sailytysaika.parse("0s").raja(nyt))
    }

    @Test
    fun `ISO-muotoinen jakso kelpaa`() {
        assertEquals(Sailytysaika.Jakso(Period.ofYears(5)), Sailytysaika.parse("P5Y"))
    }

    @Test
    fun `virheellinen arvo kaataa kaynnistyksen`() {
        assertFailsWith<IllegalArgumentException> { Sailytysaika.parse("viisi vuotta") }
        assertFailsWith<IllegalArgumentException> { Sailytysaika.parse("") }
    }
}
