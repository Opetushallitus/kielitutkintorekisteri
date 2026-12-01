package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.ilmoitukset.Ilmoitus
import fi.oph.kitu.ilmoitukset.Ilmoituskanava
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.webmvc.Links
import io.opentelemetry.api.trace.Span
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service

data class MenehtynytArvioija(
    val id: Int,
    val havainto: Menehtymishavainto,
)

@Service
class MenehtyneidenArvioijienTarkistus(
    private val repository: YkiArvioijaRepository,
    private val oppijanumeroService: OppijanumeroService,
    private val ilmoituskanava: Ilmoituskanava,
    private val timeService: TimeService,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @WithSpan
    fun tarkista(): List<MenehtynytArvioija> {
        val aktiiviset = repository.findAktiivisetArvioijat(timeService.today())
        val eranHenkilot = oppijanumeroService.getHenkilotByHenkiloOids(aktiiviset.map { it.oid }).getOrThrow()
        val henkilot = eranHenkilot + haeYksitellen(aktiiviset.map { it.oid }.filter { it !in eranHenkilot })

        val tuntemattomat = aktiiviset.filter { it.oid !in henkilot }
        if (tuntemattomat.isNotEmpty()) {
            logger.warn(
                "Oppijanumerorekisteri ei tuntenut {} aktiivista YKI-arvioijaa (id:t {})",
                tuntemattomat.size,
                tuntemattomat.map { it.id },
            )
        }

        val menehtyneet =
            aktiiviset.mapNotNull { arvioija ->
                henkilot[arvioija.oid]
                    ?.let(Menehtymishavainto::of)
                    ?.let { MenehtynytArvioija(arvioija.id, it) }
            }

        Span
            .current()
            .setAttribute("arvioijiaTarkistettu", aktiiviset.size.toLong())
            .setAttribute("arvioijiaOnrEiTuntenut", tuntemattomat.size.toLong())
            .setAttribute("menehtyneitaHavaittu", menehtyneet.size.toLong())

        if (menehtyneet.isNotEmpty()) {
            logger.info("Menehtyneiksi tai passivoiduiksi havaitut YKI-arvioijat (id:t {})", menehtyneet.map { it.id })
            ilmoituskanava.laheta(menehtyneidenIlmoitus(menehtyneet))
        }
        return menehtyneet
    }

    private fun haeYksitellen(oidit: List<Oid>): Map<Oid, OppijanumerorekisteriHenkilo> =
        oidit
            .mapNotNull { oid ->
                oppijanumeroService.getHenkiloByHenkiloOid(oid).fold(
                    ifLeft = { virhe ->
                        if (virhe is OppijanumeroException.OppijaNotFoundException) null else throw virhe
                    },
                    ifRight = { oid to it },
                )
            }.toMap()

    companion object {
        const val RIVEJA_ENINTAAN = 25

        fun menehtyneidenIlmoitus(menehtyneet: List<MenehtynytArvioija>): Ilmoitus {
            val otsikko =
                if (menehtyneet.size == 1) {
                    "1 YKI-arvioija on passivoitu tai merkitty kuolleeksi oppijanumerorekisterissä"
                } else {
                    "${menehtyneet.size} YKI-arvioijaa on passivoitu tai merkitty kuolleeksi oppijanumerorekisterissä"
                }
            val linkit =
                menehtyneet.take(RIVEJA_ENINTAAN).map {
                    "• ${Links.Yki.arvioijaIlmanPyyntoa(it.id)} – ${it.havainto.syy()}"
                }
            val loput =
                (menehtyneet.size - RIVEJA_ENINTAAN)
                    .takeIf { it > 0 }
                    ?.let { "…ja $it muuta" }

            return Ilmoitus(
                otsikko = otsikko,
                rivit =
                    listOf("Tarkista tilanne ja passivoi arviointikaudet Kielitutkintorekisterissä:") +
                        linkit +
                        listOfNotNull(loput),
            )
        }

        private fun Menehtymishavainto.syy(): String =
            when (this) {
                Menehtymishavainto.KUOLLUT -> "kuolinpäivä kirjattu"
                Menehtymishavainto.PASSIVOITU -> "passivoitu oppijanumerorekisterissä"
            }
    }
}
