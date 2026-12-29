package fi.oph.kitu.yki.suoritukset

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.raise.ensureNotNull
import fi.oph.kitu.auditlogs.AuditLogOperation
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.i18n.LocalizedString
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.koodisto.KoodistoService
import fi.oph.kitu.koodisto.rinnasteinenKoodiarvo
import fi.oph.kitu.koski.KoskiClient
import fi.oph.kitu.koski.KoskiYkiMappingError
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo
import fi.oph.kitu.security.CurrentUser
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.yki.Sukupuoli
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionTemplate

data class OppijanumeronVaihdonEsikatselu(
    val suoritus: YkiSuoritusEntity,
    val syotettyOid: Oid,
    val uusiOid: Oid,
    val henkilo: OppijanumerorekisteriHenkilo,
    val sukunimi: String,
    val etunimet: String,
    val hetu: String?,
    val sukupuoli: Sukupuoli,
    val kansalaisuus: String,
    val mitatoitavaOpiskeluoikeus: Oid?,
    val mitatoitavaVersio: YkiSuoritusEntity?,
)

sealed interface OppijanumeronVaihtoVirhe {
    val viesti: LocalizedString

    data object VirheellinenOppijanumero : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.virheellinenOppijanumero
    }

    data object SamaOppijanumero : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.samaOppijanumero
    }

    data object EiYksiloity : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.eiYksiloity
    }

    data object OnrEiLoydy : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.onrEiLoydy
    }

    data object OnrVirhe : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.onrVirhe
    }

    data object KoodistoVirhe : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.koodistoVirhe
    }

    data object EiViimeisinVersio : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.eiViimeisinVersio
    }

    data object MuuttunutSamanaikaisesti : OppijanumeronVaihtoVirhe {
        override val viesti get() = UiText.Yki.OppijanumeronVaihto.muuttunut
    }

    data class MuunnosEpaonnistui(
        val syy: String,
    ) : OppijanumeronVaihtoVirhe {
        override val viesti get() =
            UiText.Yki.OppijanumeronVaihto.muunnosEpaonnistui
                .interpolate("syy" to syy)
    }

    data class KoskiHylkasi(
        val syy: String,
    ) : OppijanumeronVaihtoVirhe {
        override val viesti get() =
            UiText.Yki.OppijanumeronVaihto.koskiHylkasi
                .interpolate("syy" to syy)
    }
}

@Service
class YkiOppijanumeronVaihtoService(
    private val suoritusRepository: YkiSuoritusRepository,
    private val korjausRepository: YkiOppijanumeronKorjausRepository,
    private val poistettuRepository: YkiPoistettuOppijanumeroRepository,
    private val oppijanumeroService: OppijanumeroService,
    private val koodistoService: KoodistoService,
    private val koskiClient: KoskiClient,
    private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    private val auditLogger: AuditLogger,
    private val timeService: TimeService,
    private val transactionTemplate: TransactionTemplate,
) {
    @WithSpan
    fun esikatsele(
        suoritus: YkiSuoritusEntity,
        syotetty: String,
    ): Either<OppijanumeronVaihtoVirhe, OppijanumeronVaihdonEsikatselu> =
        either {
            val viimeisin = suoritusRepository.findLatestBySolkiIds(listOf(suoritus.solkiId)).firstOrNull()
            ensure(viimeisin?.id == suoritus.id) { OppijanumeronVaihtoVirhe.EiViimeisinVersio }

            val syotettyOid =
                Oid
                    .parse(syotetty.trim())
                    .getOrNull()
                    ?.takeIf { it.toString().startsWith(HENKILO_OID_ETULIITE) }
            ensureNotNull(syotettyOid) { OppijanumeronVaihtoVirhe.VirheellinenOppijanumero }
            ensure(syotettyOid != suoritus.suorittajanOID) { OppijanumeronVaihtoVirhe.SamaOppijanumero }

            val henkilo =
                oppijanumeroService
                    .getHenkiloByHenkiloOid(syotettyOid)
                    .mapLeft(::onrVirhe)
                    .bind()
            val uusiOid = henkilo.oppijanumero?.let { Oid.parse(it).getOrNull() }
            ensureNotNull(uusiOid) { OppijanumeronVaihtoVirhe.EiYksiloity }
            ensure(uusiOid != suoritus.suorittajanOID) { OppijanumeronVaihtoVirhe.SamaOppijanumero }
            val sukunimi = henkilo.sukunimi
            val etunimet = henkilo.etunimet
            ensure(!sukunimi.isNullOrBlank() && !etunimet.isNullOrBlank()) { OppijanumeronVaihtoVirhe.OnrVirhe }

            val kansalaisuus =
                Either
                    .catch { kansalaisuus(henkilo) }
                    .mapLeft { OppijanumeronVaihtoVirhe.KoodistoVirhe }
                    .bind()

            val mitatoitavaVersio =
                suoritus.suorittajanOID?.let { suoritusRepository.findKoskeenSiirrettyVersio(suoritus.solkiId, it) }

            OppijanumeronVaihdonEsikatselu(
                suoritus = suoritus,
                syotettyOid = syotettyOid,
                uusiOid = uusiOid,
                henkilo = henkilo,
                sukunimi = sukunimi,
                etunimet = etunimet,
                hetu = henkilo.hetu?.takeIf { suoritusRepository.hetuSaaTallentaa(suoritus.tutkintopaiva) },
                sukupuoli = sukupuoli(henkilo.sukupuoli),
                kansalaisuus = kansalaisuus,
                mitatoitavaOpiskeluoikeus = mitatoitavaVersio?.koskiOpiskeluoikeus,
                mitatoitavaVersio = mitatoitavaVersio,
            )
        }

    @WithSpan
    fun vaihda(
        suoritus: YkiSuoritusEntity,
        syotetty: String,
        vahvistettuUusiOid: String,
    ): Either<OppijanumeronVaihtoVirhe, Int> =
        either {
            val esikatselu =
                esikatsele(suoritus, syotetty)
                    .mapLeft {
                        if (it == OppijanumeronVaihtoVirhe.EiViimeisinVersio) {
                            OppijanumeronVaihtoVirhe.MuuttunutSamanaikaisesti
                        } else {
                            it
                        }
                    }.bind()
            ensure(esikatselu.uusiOid.toString() == vahvistettuUusiOid.trim()) {
                OppijanumeronVaihtoVirhe.MuuttunutSamanaikaisesti
            }

            esikatselu.mitatoitavaVersio?.let { versio ->
                val pyynto =
                    koskiYkiRequestMapper
                        .ykiSuoritusToKoskiRequest(versio)
                        .mapLeft { OppijanumeronVaihtoVirhe.MuunnosEpaonnistui(it.kuvaus()) }
                        .bind()
                        .mitatoi(timeService.today())
                Either
                    .catch { koskiClient.put(pyynto) }
                    .mapLeft { OppijanumeronVaihtoVirhe.KoskiHylkasi(it.message ?: it.toString()) }
                    .bind()
            }

            tallenna(esikatselu)
        }

    private fun tallenna(esikatselu: OppijanumeronVaihdonEsikatselu): Int {
        val suoritus = esikatselu.suoritus
        val nyt = timeService.now()
        val korjaaja = CurrentUser.oid() ?: error("Oppijanumeron vaihto vaatii kirjautuneen virkailijan")
        val aiempiKorjaus = korjausRepository.find(suoritus.solkiId)
        val poistetut = poistettuRepository.findPoistetut(suoritus.solkiId)
        val korjattavatOidit = suoritus.suorittajanOID?.let(::listOf) ?: poistetut
        val alkuperainenOid =
            if (aiempiKorjaus != null && aiempiKorjaus.korjattuOid in korjattavatOidit) {
                aiempiKorjaus.alkuperainenOid
            } else {
                korjattavatOidit.firstOrNull()
            }
        val uusiVersio =
            suoritus
                .copy(
                    id = null,
                    suorittajanOID = esikatselu.uusiOid,
                    sukunimi = esikatselu.sukunimi,
                    etunimet = esikatselu.etunimet,
                    hetu = esikatselu.hetu,
                    sukupuoli = esikatselu.sukupuoli,
                    kansalaisuus = esikatselu.kansalaisuus,
                    lastModified = nyt,
                    receivedAt = nyt,
                    koskiOpiskeluoikeus = null,
                    koskiSiirtoKasitelty = false,
                    koskiSiirretty = null,
                    koskiMitatoity = null,
                ).also { it.ilmoitetutOsakokeet = suoritus.ilmoitetutOsakokeet }

        return transactionTemplate.execute {
            esikatselu.mitatoitavaOpiskeluoikeus?.let {
                suoritusRepository.merkitseOpiskeluoikeusMitatoiduksi(suoritus.solkiId, it, nyt)
            }
            val uusiId =
                suoritusRepository.save(uusiVersio, updateOnConflict = false, forceWrite = true)
                    ?: error("Suorituksen ${suoritus.solkiId} uuden version tallennus ei palauttanut tunnistetta")
            korjausRepository.tallenna(
                OppijanumeronKorjaus(
                    solkiId = suoritus.solkiId,
                    alkuperainenOid = alkuperainenOid,
                    korjattuOid = esikatselu.uusiOid,
                    sukunimi = esikatselu.sukunimi,
                    etunimet = esikatselu.etunimet,
                    hetu = esikatselu.hetu,
                    sukupuoli = esikatselu.sukupuoli,
                    kansalaisuus = esikatselu.kansalaisuus,
                    korjattu = nyt,
                    korjaajaOid = korjaaja,
                ),
            )
            poistettuRepository.peruPoisto(suoritus.solkiId, esikatselu.uusiOid)
            auditoi(suoritus, uusiId, esikatselu)
            uusiId
        }!!
    }

    private fun auditoi(
        suoritus: YkiSuoritusEntity,
        uusiId: Int,
        esikatselu: OppijanumeronVaihdonEsikatselu,
    ) {
        auditLogger.logAllInternalOnly("Yki suorituksen oppijanumero vaihdettu", listOf(suoritus)) {
            arrayOf(
                "suoritus.id" to it.id,
                "suoritus.uusi_id" to uusiId,
                "suoritus.solki_id" to it.solkiId,
                "suoritus.vanha_suorittajan_oid" to it.suorittajanOID,
                "suoritus.uusi_suorittajan_oid" to esikatselu.uusiOid,
                "koski.mitatoity_opiskeluoikeus" to esikatselu.mitatoitavaOpiskeluoikeus,
            )
        }
        suoritus.suorittajanOID?.let { auditLogger.log(AuditLogOperation.YkiSuoritusOppijanumeroVaihdettu, it) }
        auditLogger.log(AuditLogOperation.YkiSuoritusOppijanumeroVaihdettu, esikatselu.uusiOid)
    }

    private fun kansalaisuus(henkilo: OppijanumerorekisteriHenkilo): String =
        henkilo.kansalaisuus
            .orEmpty()
            .mapNotNull { it.kansalaisuusKoodi }
            .firstNotNullOfOrNull { koodistoService.rinnasteinenKoodiarvo("maatjavaltiot2", it, "maatjavaltiot1") }
            ?: TUNTEMATON_KANSALAISUUS

    private fun sukupuoli(onrSukupuoli: String?): Sukupuoli =
        when (onrSukupuoli) {
            "1" -> Sukupuoli.M
            "2" -> Sukupuoli.N
            else -> Sukupuoli.E
        }

    companion object {
        private const val HENKILO_OID_ETULIITE = "1.2.246.562.24."
        private const val TUNTEMATON_KANSALAISUUS = "XXX"
    }
}

private fun onrVirhe(virhe: OppijanumeroException): OppijanumeronVaihtoVirhe =
    when (virhe) {
        is OppijanumeroException.OppijaNotFoundException -> OppijanumeronVaihtoVirhe.OnrEiLoydy
        is OppijanumeroException.OppijaNotIdentifiedException -> OppijanumeronVaihtoVirhe.EiYksiloity
        else -> OppijanumeronVaihtoVirhe.OnrVirhe
    }

internal fun KoskiYkiMappingError.kuvaus(): String =
    when (this) {
        is KoskiYkiMappingError.EstoSyyt -> syyt.joinToString("; ")
        is KoskiYkiMappingError.InvalidArvosana -> cause.message.orEmpty()
        is KoskiYkiMappingError.InvalidKoodistoValue -> cause.message.orEmpty()
    }
