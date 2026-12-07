package fi.oph.kitu.yki.arvioijat.hakemus

import arrow.core.getOrElse
import fi.oph.kitu.ataru.AtaruClient
import fi.oph.kitu.ataru.SiirtoHakemus
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.util.defaultObjectMapper
import fi.oph.kitu.yki.arvioijat.YkiArvioijaError
import fi.oph.kitu.yki.arvioijat.YkiArvioijaService
import fi.oph.kitu.yki.arvioijat.solki.SolkiArvioijaRequest
import fi.oph.kitu.yki.arvioijat.solki.SolkiKoulutettavaClient
import io.opentelemetry.api.trace.Span
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.slf4j.LoggerFactory
import java.security.MessageDigest
import java.time.OffsetDateTime
import java.time.ZoneOffset

data class Koulutettavayhteenveto(
    val lahetetty: Int = 0,
    val eiMuutosta: Int = 0,
    val joRekisterissa: Int = 0,
    val odottaaYksilointia: Int = 0,
    val yritetaanUudelleen: Int = 0,
    val epaonnistui: Int = 0,
)

/**
 * Lahettaa Solkiin koulutettavina hakijat, joiden hakemus on atarussa kasittelyssa ja joiden
 * kielitaitovaatimus tayttyy ([ArvioijahakemusKriteeri.koulutettavienTilat]). Hakijasta ei synny
 * arvioijaa eika tarkistettavaa hakemusta: rekisteriin han tulee vasta, kun hakemus on atarussa
 * kasitelty ja virkailija vahvistaa sen.
 *
 * Sama hakija lahetetaan uudelleen vain, kun sanoman sisalto muuttuu. Rekisterissa jo olevaa
 * arvioijaa ei laheteta, koska sanoma avaimennetaan oppijanumerolla ja korvaisi Solkissa arvioijan
 * tiedot koulutettavan tiedoilla.
 */
open class KoulutettavienLahetysService(
    private val ataru: AtaruClient,
    private val lomake: ArvioijahakemusLomake,
    private val repository: KoulutettavaRepository,
    private val arvioijaService: YkiArvioijaService,
    private val solki: SolkiKoulutettavaClient,
    private val timeService: TimeService,
    private val auditLogger: AuditLogger,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @WithSpan("ataru.arvioijahakemus.koulutettavat")
    open fun laheta(): Koulutettavayhteenveto {
        val puutteet = lomake.puutteet()
        check(puutteet.isEmpty()) {
            "Arvioijahakemuslomakkeen asetukset (kitu.ataru.arvioijahakemus) ovat puutteelliset: ${puutteet.joinToString()}"
        }
        val avaimet =
            ataru
                .haeHakemusavaimet(
                    lomake.lomakkeenAvain,
                    ArvioijahakemusKriteeri.atarunSuodatus,
                    ArvioijahakemusKriteeri.koulutettavienTilat,
                ).getOrElse { throw it }
                .map { it.key }
        repository.poistaVanhentuneet(avaimet)
        if (avaimet.isEmpty()) return Koulutettavayhteenveto()

        val lahetetyt = repository.haeKaikki().associateBy { it.hakemusOid }
        val hetki = timeService.now().atOffset(ZoneOffset.UTC)
        val tulokset =
            ataru
                .haeHakemukset(avaimet)
                .getOrElse { throw it }
                .mapIndexed { indeksi, alkio ->
                    alkio.fold(
                        ifLeft = {
                            logger.error(
                                "Koulutettavien siirron alkiota $indeksi (hakemus ${it.hakemusOid}) ei voitu jäsentää (polku: ${it.polku})",
                            )
                            Tulos.Epaonnistui
                        },
                        ifRight = { hakemus ->
                            try {
                                kasittele(hakemus, lahetetyt[hakemus.hakemusOid], hetki)
                            } catch (e: Exception) {
                                logger.error("Koulutettavan lähetys hakemukselta ${hakemus.hakemusOid} epäonnistui", e)
                                Tulos.Epaonnistui
                            }
                        },
                    )
                }

        val lahetetty = tulokset.filterIsInstance<Tulos.Lahetetty>()
        auditLogger.logAllInternalOnly("Yki arvioijahakija lahetetty Solkiin koulutettavana", lahetetty) {
            arrayOf("arvioija.oid" to it.arvioijaOid, "hakemus.oid" to it.hakemusOid)
        }

        val yhteenveto =
            Koulutettavayhteenveto(
                lahetetty = lahetetty.size,
                eiMuutosta = tulokset.count { it == Tulos.EiMuutosta },
                joRekisterissa = tulokset.count { it == Tulos.JoRekisterissa },
                odottaaYksilointia = tulokset.count { it == Tulos.OdottaaYksilointia },
                yritetaanUudelleen = tulokset.count { it == Tulos.YritetaanUudelleen },
                epaonnistui = tulokset.count { it == Tulos.Epaonnistui },
            )
        Span.current().apply {
            setAttribute("koulutettavat.lahetetty", yhteenveto.lahetetty.toLong())
            setAttribute("koulutettavat.eiMuutosta", yhteenveto.eiMuutosta.toLong())
            setAttribute("koulutettavat.joRekisterissa", yhteenveto.joRekisterissa.toLong())
            setAttribute("koulutettavat.odottaaYksilointia", yhteenveto.odottaaYksilointia.toLong())
            setAttribute("koulutettavat.yritetaanUudelleen", yhteenveto.yritetaanUudelleen.toLong())
            setAttribute("koulutettavat.epaonnistui", yhteenveto.epaonnistui.toLong())
        }
        check(yhteenveto.epaonnistui == 0) {
            "${yhteenveto.epaonnistui} koulutettavan lähetys Solkiin epäonnistui, ks. lokit"
        }
        return yhteenveto
    }

    private fun kasittele(
        hakemus: SiirtoHakemus,
        aiempi: LahetettyKoulutettava?,
        hetki: OffsetDateTime,
    ): Tulos {
        val kartoitettu =
            lomake.kartoita(hakemus).getOrElse { virheet ->
                logger.warn(
                    "Koulutettavan hakemusta ${hakemus.hakemusOid} ei voitu kartoittaa: " +
                        virheet.map { it.tyyppi }.distinct().joinToString(),
                )
                return Tulos.Epaonnistui
            }
        val henkilo =
            arvioijaService.haeHenkilotiedot(hakemus.personOid).getOrElse { virhe ->
                return when {
                    virhe is YkiArvioijaError.OppijaaEiYksiloity -> {
                        Tulos.OdottaaYksilointia
                    }

                    virhe is YkiArvioijaError.OppijanumeroaEiSaatu &&
                        virhe.syy !is OppijanumeroException.OppijaNotFoundException -> {
                        logger.warn(
                            "Koulutettavan hakemus ${hakemus.hakemusOid} yritetään uudelleen: " +
                                "Oppijanumerorekisterin kysely epäonnistui: ${virhe.syy.message}",
                        )
                        Tulos.YritetaanUudelleen
                    }

                    else -> {
                        logger.warn(
                            "Koulutettavan hakemuksen ${hakemus.hakemusOid} henkilötietoja ei saatu: ${virhe.javaClass.simpleName}",
                        )
                        Tulos.Epaonnistui
                    }
                }
            }
        if (henkilo.olemassaolevaMerkinta != null) return Tulos.JoRekisterissa

        val arvioijaOid = henkilo.arvioijaOid.toString()
        val sisalto = SolkiArvioijaRequest.koulutettava(henkilo, kartoitettu, versio = null)
        val tiiviste = tiiviste(sisalto)
        if (aiempi?.tiiviste == tiiviste && aiempi.lahetysvirhe == null) return Tulos.EiMuutosta

        return solki.laheta(sisalto.copy(versio = hetki)).fold(
            ifLeft = { virhe ->
                logger.warn("Koulutettavan lähetys hakemukselta ${hakemus.hakemusOid} epäonnistui: ${virhe.message}")
                repository.merkitseLahetysvirhe(hakemus.hakemusOid, arvioijaOid, virhe.debugString(), hetki)
                Tulos.Epaonnistui
            },
            ifRight = {
                repository.merkitseLahetetyksi(hakemus.hakemusOid, arvioijaOid, tiiviste, hetki)
                Tulos.Lahetetty(hakemus.hakemusOid, arvioijaOid)
            },
        )
    }

    private fun tiiviste(sisalto: SolkiArvioijaRequest): String =
        MessageDigest
            .getInstance("SHA-256")
            .digest(defaultObjectMapper.writeValueAsBytes(sisalto))
            .joinToString("") { "%02x".format(it) }

    private sealed interface Tulos {
        data class Lahetetty(
            val hakemusOid: String,
            val arvioijaOid: String,
        ) : Tulos

        data object EiMuutosta : Tulos

        data object JoRekisterissa : Tulos

        data object OdottaaYksilointia : Tulos

        data object YritetaanUudelleen : Tulos

        data object Epaonnistui : Tulos
    }
}
