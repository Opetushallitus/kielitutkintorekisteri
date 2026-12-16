package fi.oph.kitu.yki.arvioijat

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.left
import arrow.core.nonEmptyListOf
import arrow.core.right
import fi.oph.kitu.auditlogs.AuditLogOperation
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.util.validation.Validation.ValidationError
import fi.oph.kitu.util.validation.validate
import fi.oph.kitu.yki.arvioijat.solki.Lahetystulos
import fi.oph.kitu.yki.arvioijat.solki.SolkiArvioijaService
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.stereotype.Service
import java.time.OffsetDateTime
import java.time.ZoneOffset

@Service
class YkiArvioijaService(
    private val repository: YkiArvioijaRepository,
    private val kausiRepository: YkiArvioijaKausiRepository,
    private val tallennaArvioijaValidation: TallennaArvioijaValidation,
    private val paivitaArvioijanTiedotValidation: PaivitaArvioijanTiedotValidation,
    private val oppijanumeroService: OppijanumeroService,
    private val auditLogger: AuditLogger,
    private val timeService: TimeService,
    private val solki: SolkiArvioijaService,
    private val asetukset: ArvioijarekisteriAsetukset,
) {
    @WithSpan
    fun haeSivullinen(params: YkiArvioijaParams): List<YkiArvioijaListRow> =
        repository.findForListView(params, timeService.today()).also { rows ->
            auditLogger.logAllInternalOnly("Yki arvioija viewed", rows.filter { it.arvioijaOid != null }) {
                arrayOf("arvioija.oid" to it.arvioijaOid.toString())
            }
        }

    @WithSpan
    fun laske(params: YkiArvioijaParams): Int = repository.countForListView(params, timeService.today())

    /** CSV-vientiin: koko suodatettu joukko ilman sivutusta. */
    @WithSpan
    fun haeKaikki(params: YkiArvioijaParams): List<YkiArvioijaListRow> =
        haeSivullinen(params.copy(page = 1, limit = Int.MAX_VALUE))

    @WithSpan
    fun haeArvioija(id: Int): YkiArvioijaEntity? =
        repository.findArvioijaById(id)?.also {
            auditLogger.log(AuditLogOperation.YkiArvioijaViewed, it.arvioijaOid)
        }

    /** ONR-kyselyn epaonnistuminen on eri asia kuin "ei turvakieltoa", ks. [Turvakieltotieto]. */
    @WithSpan
    fun haeTurvakielto(oid: Oid): Turvakieltotieto = haeOnrTila(oid).turvakielto

    @WithSpan
    fun haeOnrTila(oid: Oid): ArvioijanOnrTila =
        oppijanumeroService.getHenkiloByMasterOid(oid).fold(
            ifLeft = { ArvioijanOnrTila(Turvakieltotieto.EI_TIEDOSSA, null) },
            ifRight = {
                ArvioijanOnrTila(
                    turvakielto = if (it.turvakielto == true) Turvakieltotieto.ON else Turvakieltotieto.EI,
                    menehtymishavainto = Menehtymishavainto.of(it),
                )
            },
        )

    @WithSpan
    fun haeHenkilotiedot(oppijanumero: String?): Either<YkiArvioijaError, ArvioijanEsitaytto> =
        haeOid(oppijanumero).flatMap { oid -> haeEsitaytto(oid) }

    @WithSpan
    fun luoArvioija(
        komento: TallennaArvioija,
        tekija: Oid?,
        odotettuMuokkaushetki: OffsetDateTime? = null,
    ): Either<YkiArvioijaError, YkiArvioijaEntity> =
        tallennaArvioijaValidation
            .validate(komento)
            .mapLeft { YkiArvioijaError.Validointivirheet(it) }
            .flatMap { validoitu ->
                // Lisayslomakkeelle voi paatya myos jo rekisterissa oleva arvioija (jatkokausi),
                // jolloin tallennus paivittaa merkintaa eika aloita sita alusta.
                val olemassaoleva = repository.findByArvioijaOid(validoitu.arvioijaOid)
                konfliktiVirheeksi {
                    repository.tallennaArvioijaJaKausi(
                        validoitu.toEntity().copy(passivoitu = olemassaoleva?.passivoitu),
                        validoitu.toKausi(),
                        timeService.today(),
                        tekija,
                        odotettuMuokkaushetki,
                    )
                }.flatMap { id ->
                    auditLogger.log(
                        if (olemassaoleva == null) {
                            AuditLogOperation.YkiArvioijaCreated
                        } else {
                            AuditLogOperation.YkiArvioijaUpdated
                        },
                        validoitu.arvioijaOid,
                    )
                    lahetaSolkiin(id)
                }
            }

    /**
     * Passivointi paattaa voimassa olevat ja tulevat kaudet tahan paivaan, mutta vain kiristaen:
     * nappi tarjotaan myos luonnollisesti paattyneelle merkinnalle, eika klikkaus saa pidentaa
     * vanhentunutta arviointioikeutta. Sailytysajan laskenta alkaa passivointihetkesta, joten
     * aiemmin passivoidun leimaa ei siirreta eteenpain.
     */
    @WithSpan
    fun passivoiArvioija(
        id: Int,
        tekija: Oid?,
    ): Either<YkiArvioijaError, YkiArvioijaEntity> {
        val olemassaoleva = repository.findArvioijaById(id) ?: return YkiArvioijaError.ArvioijaaEiLoydy.left()

        repository.passivoiArvioija(id, timeService.now().atOffset(ZoneOffset.UTC), timeService.today(), tekija)
        auditLogger.log(AuditLogOperation.YkiArvioijaPassivated, olemassaoleva.arvioijaOid)

        return lahetaSolkiin(id)
    }

    @WithSpan
    fun anonymisoiSailytysajanYlittaneet(): Int {
        val nyt = timeService.now()
        val anonymisoidut =
            repository.anonymisoiSailytysajanYlittaneet(
                tanaan = nyt.atZone(TimeService.zoneId).toLocalDate(),
                raja = asetukset.sailytysaika.raja(nyt),
            )

        // Ajastetussa tehtavassa ei ole AuditContextia, joten auditLogger.log ei toimi.
        auditLogger.logAllInternalOnly("Yki arvioija anonymisoitu sailytysajan umpeuduttua", anonymisoidut) { oid ->
            arrayOf("arvioija.oid" to oid.toString())
        }

        if (anonymisoidut.isNotEmpty()) solki.lahetaPoistot()

        return anonymisoidut.size
    }

    /**
     * Virkailijan kaynnistama uusintalahetys virhetilanteen jalkeen. Toimii myos silloin, kun
     * automaattinen lahetys on kytketty pois, jotta integraatiota voi kokeilla rivi kerrallaan.
     */
    @WithSpan
    fun lahetaUudelleen(id: Int): Either<YkiArvioijaError, Lahetystulos> {
        val arvioija = repository.findArvioijaById(id) ?: return YkiArvioijaError.ArvioijaaEiLoydy.left()

        // Lahetys vie henkilotietoja ulos jarjestelmasta virkailijan komennosta, joten se kuuluu
        // auditlokiin siina missa muutkin kirjoituspolut.
        auditLogger.log(AuditLogOperation.YkiArvioijaSolkiinLahetetty, arvioija.arvioijaOid)

        return solki.lahetaArvioijaKasin(arvioija).right()
    }

    /**
     * Yksi synkroninen lahetysyritys tallennuksen jalkeen (§5.3): virkailija nakee tuloksen heti.
     * Epaonnistuminen ei kaada tallennusta, vaan rivi jaa lahetysjonoon.
     */
    private fun lahetaSolkiin(id: Int): Either<YkiArvioijaError, YkiArvioijaEntity> {
        val tallennettu = repository.findArvioijaById(id) ?: return YkiArvioijaError.ArvioijaaEiLoydy.left()
        solki.lahetaArvioija(tallennettu)
        return repository.findArvioijaById(id)?.right() ?: YkiArvioijaError.ArvioijaaEiLoydy.left()
    }

    /**
     * Tarpeen ennen lomakkeen kenttatarkistuksia: ilman tata tuntemattomalle id:lle lahetetty
     * vajaa lomake saisi vastaukseksi 200:n ja lomakesivun 404:n sijaan.
     */
    @WithSpan
    fun onOlemassa(id: Int): Boolean = repository.findArvioijaById(id) != null

    /** Vain yhteystiedot: kaudet muokataan omilla reiteillaan. */
    @WithSpan
    fun paivitaArvioija(
        id: Int,
        komento: PaivitaArvioijanTiedot,
        tekija: Oid?,
        odotettuMuokkaushetki: OffsetDateTime? = null,
    ): Either<YkiArvioijaError, YkiArvioijaEntity> {
        val olemassaoleva = repository.findArvioijaById(id) ?: return YkiArvioijaError.ArvioijaaEiLoydy.left()

        // Polun id ratkaisee kenen tietoja muokataan, ei lomakkeen piilokentta.
        val kohdistettu = komento.copy(arvioijaOid = olemassaoleva.arvioijaOid)

        return paivitaArvioijanTiedotValidation
            .validate(kohdistettu)
            .mapLeft { YkiArvioijaError.Validointivirheet(it) }
            .flatMap { validoitu ->
                konfliktiVirheeksi {
                    repository.tallenna(
                        olemassaoleva.copy(
                            sukunimi = validoitu.sukunimi,
                            etunimet = validoitu.etunimet,
                            sahkopostiosoite = validoitu.sahkopostiosoite,
                            puhelinnumero = validoitu.puhelinnumero,
                            katuosoite = validoitu.katuosoite,
                            postinumero = validoitu.postinumero,
                            postitoimipaikka = validoitu.postitoimipaikka,
                        ),
                        tekija,
                        odotettuMuokkaushetki = odotettuMuokkaushetki,
                    )
                }.flatMap {
                    auditLogger.log(AuditLogOperation.YkiArvioijaUpdated, validoitu.arvioijaOid)
                    lahetaSolkiin(id)
                }
            }
    }

    private fun konfliktiVirheeksi(tallenna: () -> Int): Either<YkiArvioijaError, Int> =
        try {
            tallenna().right()
        } catch (_: OptimisticLockingFailureException) {
            YkiArvioijaError.MuokattuSamanaikaisesti.left()
        }

    private fun haeOid(oppijanumero: String?): Either<YkiArvioijaError, Oid> {
        val syote =
            oppijanumero?.trim()?.takeIf { it.isNotEmpty() }
                ?: return virhe("oppijanumero", "Oppijanumero on pakollinen tieto").left()

        val syotetty =
            Oid.parse(syote).getOrNull()
                ?: return virhe("oppijanumero", "Oppijanumero on virheellinen").left()

        // Virkailija voi syottaa duplikaatin OIDin. Rekisteri avaimennetaan master-OIDilla, joten
        // ilman ratkaisua sama henkilo saisi toisen merkinnan eika olemassa olevaa loydettaisi.
        // getOppijanumero ei putoa takaisin henkilo-OIDiin, joten yksiloimaton henkilo hylataan.
        return oppijanumeroService.getOppijanumero(syotetty).mapLeft { onrVirhe ->
            when (onrVirhe) {
                is OppijanumeroException.OppijaNotIdentifiedException -> YkiArvioijaError.OppijaaEiYksiloity(syotetty)
                else -> YkiArvioijaError.OppijanumeroaEiSaatu(onrVirhe)
            }
        }
    }

    private fun haeEsitaytto(oid: Oid): Either<YkiArvioijaError, ArvioijanEsitaytto> =
        oppijanumeroService
            .getHenkiloByMasterOid(oid)
            .mapLeft { YkiArvioijaError.OppijanumeroaEiSaatu(it) }
            .map { henkilo ->
                val yhteystiedot =
                    henkilo.yhteystiedotRyhma
                        .orEmpty()
                        .flatMap { it.yhteystieto.orEmpty() }

                val olemassaoleva = repository.findByArvioijaOid(oid)

                fun arvo(tyyppi: String): String? =
                    yhteystiedot
                        .firstOrNull { it.yhteystietoTyyppi == tyyppi && !it.yhteystietoArvo.isNullOrBlank() }
                        ?.yhteystietoArvo

                ArvioijanEsitaytto(
                    arvioijaOid = oid,
                    sukunimi = henkilo.sukunimi.orEmpty(),
                    etunimet = henkilo.etunimet.orEmpty(),
                    sahkopostiosoite = arvo("YHTEYSTIETO_SAHKOPOSTI"),
                    puhelinnumero = arvo("YHTEYSTIETO_MATKAPUHELINNUMERO") ?: arvo("YHTEYSTIETO_PUHELINNUMERO"),
                    katuosoite = arvo("YHTEYSTIETO_KATUOSOITE"),
                    postinumero = arvo("YHTEYSTIETO_POSTINUMERO"),
                    postitoimipaikka = arvo("YHTEYSTIETO_KAUPUNKI"),
                    turvakielto = if (henkilo.turvakielto == true) Turvakieltotieto.ON else Turvakieltotieto.EI,
                    olemassaolevaMerkinta = olemassaoleva,
                    ajankohtaisetOikeudet =
                        olemassaoleva
                            ?.id
                            ?.let { kausiRepository.findAjankohtaisetOikeudet(it.toInt(), timeService.today()) }
                            .orEmpty(),
                    syntymaaika = henkilo.syntymaaika,
                )
            }

    private fun virhe(
        kentta: String,
        viesti: String,
    ) = YkiArvioijaError.Validointivirheet(nonEmptyListOf(ValidationError(listOf(kentta), viesti)))
}
