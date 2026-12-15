package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.util.TimeService
import org.springframework.boot.convert.DurationStyle
import org.springframework.boot.convert.PeriodStyle
import java.time.Duration
import java.time.Instant
import java.time.Period

/**
 * Arvioijarekisterimerkinnan sailytysaika viimeisen arviointikauden paattymisesta. Vuodet ovat
 * kalenterivuosia ([Period]), mutta testiymparistossa riittaa tunti ([Duration]).
 */
sealed interface Sailytysaika {
    /** Hetki, jota ennen paattynyt merkinta on sailytysajan ylittanyt. */
    fun raja(nyt: Instant): Instant

    data class Kesto(
        val kesto: Duration,
    ) : Sailytysaika {
        override fun raja(nyt: Instant): Instant = nyt.minus(kesto)
    }

    data class Jakso(
        val jakso: Period,
    ) : Sailytysaika {
        override fun raja(nyt: Instant): Instant = nyt.atZone(TimeService.zoneId).minus(jakso).toInstant()
    }

    companion object {
        fun parse(arvo: String): Sailytysaika =
            runCatching { Kesto(DurationStyle.detectAndParse(arvo)) }
                .recoverCatching { Jakso(PeriodStyle.detectAndParse(arvo)) }
                .getOrElse { throw IllegalArgumentException("Virheellinen arvioijien sailytysaika: '$arvo'", it) }
    }
}
