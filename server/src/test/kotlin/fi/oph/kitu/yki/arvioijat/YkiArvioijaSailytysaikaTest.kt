package fi.oph.kitu.yki.arvioijat

import arrow.core.Either
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Instant
import java.time.LocalDate
import java.time.OffsetDateTime
import java.time.ZoneOffset
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiArvioijaSailytysaikaTest(
    @param:Autowired private val repository: YkiArvioijaRepository,
    @param:Autowired private val kausiRepository: YkiArvioijaKausiRepository,
    @param:Autowired private val poistoRepository: YkiArvioijaPoistoRepository,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
    @param:Autowired private val service: YkiArvioijaService,
    @param:Autowired private val timeService: TestTimeService,
) {
    private val hetki = Instant.parse("2026-06-01T09:00:00Z")
    private val tanaan = LocalDate.of(2026, 6, 1)
    private val umpeutunut = tanaan.minusDays(1)
    private val sailyva = tanaan
    private val oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow()

    @BeforeEach
    @AfterEach
    fun nukeDb() {
        jdbcTemplate.update("DELETE FROM yki_arvioijahakemus")
        jdbcTemplate.update("DELETE FROM yki_arvioija")
        jdbcTemplate.update("DELETE FROM yki_arvioija_poisto")
    }

    private fun anonymisoi(): Int {
        var anonymisoidut = 0
        timeService.runWithFixedClock(hetki) { anonymisoidut = service.anonymisoiSailytysajanYlittaneet() }
        return anonymisoidut
    }

    private fun rivi(id: Int): Map<String, Any?> =
        jdbcTemplate.queryForMap("SELECT * FROM yki_arvioija WHERE id = ?", id)

    @Test
    fun `umpeutuneen merkinnan henkilotiedot tyhjennetaan mutta kaudet sailyvat`() {
        val id = tallenna(kaudenPaattymispaiva = umpeutunut, ashaNumero = "OPH-1234-2021")
        jdbcTemplate.update(
            "UPDATE yki_arvioija SET henkilotunnus = '010180-9026', puhelinnumero = '0401234567', " +
                "solki_tunnus = 'A00001', solki_lahetysvirhe = 'oppijanumero: $oid' WHERE id = ?",
            id,
        )
        val muutoslokinRivit = repository.findKausihistoria(id).size

        assertEquals(1, anonymisoi())

        assertNull(repository.findArvioijaById(id), "anonymisoitu merkinta ei nay")
        assertNull(repository.findByArvioijaOid(oid), "anonymisoitu merkinta ei ole rekisterissa")
        val rivi = rivi(id)
        assertNotNull(rivi["anonymisoitu"])
        assertEquals(oid.toString(), rivi["arvioija_oid"], "oppijanumero sailyy")
        listOf(
            "henkilotunnus",
            "sukunimi",
            "etunimet",
            "sahkopostiosoite",
            "katuosoite",
            "postinumero",
            "postitoimipaikka",
            "puhelinnumero",
            "solki_tunnus",
            "solki_lahetysvirhe",
        ).forEach { sarake -> assertNull(rivi[sarake], sarake) }
        assertNotNull(rivi["arvioijan_ensimmainen_rekisterointipaiva"])

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(umpeutunut, kausi.paattymispaiva)
        assertNull(kausi.ashaNumero)
        val historia = repository.findKausihistoria(id)
        assertEquals(muutoslokinRivit, historia.size, "muutosloki sailyy")
        assertTrue(historia.all { it.ashaNumero == null }, "muutoslokin ASHA-numerot tyhjennetaan")
        assertEquals(
            listOf(Tutkintokieli.FIN to listOf("PT")),
            jdbcTemplate.query(
                """
                SELECT oikeus.kieli, oikeus.tasot
                FROM yki_arvioija_arviointikausi_oikeus oikeus
                JOIN yki_arvioija_arviointikausi kausi ON kausi.id = oikeus.kausi_id
                WHERE kausi.arvioija_id = ?
                """.trimIndent(),
                { rs, _ ->
                    Tutkintokieli.valueOf(rs.getString("kieli")) to
                        (rs.getArray("tasot").array as Array<*>).map { it.toString() }
                },
                id,
            ),
        )
    }

    @Test
    fun `anonymisoidusta merkinnasta kirjataan poistoilmoitus Solki-jonoon alkuperaisella oppijanumerolla`() {
        tallenna(kaudenPaattymispaiva = umpeutunut)

        anonymisoi()

        assertEquals(oid, poistoRepository.findLahetettavat().single().arvioijaOid)
    }

    @Test
    fun `sailyvasta merkinnasta ei kirjata poistoilmoitusta`() {
        tallenna(kaudenPaattymispaiva = sailyva)

        anonymisoi()

        assertEquals(0, poistoRepository.findLahetettavat().size)
    }

    @Test
    fun `tanaan paattyva kausi suojaa anonymisoinnilta`() {
        val id = tallenna(kaudenPaattymispaiva = sailyva)

        assertEquals(0, anonymisoi())
        assertEquals(oid, repository.findArvioijaById(id)?.arvioijaOid)
    }

    @Test
    fun `voimassa oleva arviointioikeus suojaa anonymisoinnilta`() {
        val id = tallenna(kaudenPaattymispaiva = umpeutunut, toinenOikeus = tanaan.plusYears(1))

        assertEquals(0, anonymisoi(), "yksikin voimassa oleva oikeus riittaa suojaksi")
        assertNotNull(repository.findArvioijaById(id))
    }

    @Test
    fun `merkinta jonka kausi on avoin ei anonymisoidu koskaan`() {
        val id = tallenna(kaudenPaattymispaiva = null)

        assertEquals(0, anonymisoi(), "avoimella kaudella ei ole sailytysajan alkuhetkea")
        assertNotNull(repository.findArvioijaById(id))
    }

    @Test
    fun `merkinta ilman kausia ei anonymisoidu`() {
        val id = repository.tallenna(arvioija(oid = oid, oikeudet = emptyList()))

        assertEquals(0, anonymisoi())
        assertNotNull(repository.findArvioijaById(id))
    }

    @Test
    fun `vanha passivointileima ei aloita sailytysaikaa vaan viimeisen kauden paattyminen`() {
        val id =
            tallenna(
                kaudenPaattymispaiva = sailyva,
                passivoitu = umpeutunut.atStartOfDay().atOffset(ZoneOffset.UTC),
            )

        assertEquals(0, anonymisoi())
        assertNotNull(repository.findArvioijaById(id))
    }

    @Test
    fun `tunnin sailytysaika alkaa paattymispaivaa seuraavana keskiyona Suomen aikaa`() {
        val eilen = tanaan.minusDays(1)
        val id = tallenna(kaudenPaattymispaiva = eilen)
        val tunti = Sailytysaika.parse("1h")

        val puoliYksi = Instant.parse("2026-05-31T21:30:00Z")
        assertEquals(emptyList(), repository.anonymisoiSailytysajanYlittaneet(tanaan, tunti.raja(puoliYksi)))
        assertNotNull(repository.findArvioijaById(id), "klo 00.30 tunti ei ole vielä kulunut")

        val puoliKaksi = Instant.parse("2026-05-31T22:30:00Z")
        assertEquals(listOf(oid), repository.anonymisoiSailytysajanYlittaneet(tanaan, tunti.raja(puoliKaksi)))
        assertNull(repository.findArvioijaById(id))
    }

    @Test
    fun `toinen ajo ei kasittele anonymisoitua merkintaa uudelleen`() {
        tallenna(kaudenPaattymispaiva = umpeutunut)
        assertEquals(1, anonymisoi())
        poistoRepository.findLahetettavat().forEach { poistoRepository.merkitseLahetetyksi(it.id) }

        assertEquals(0, anonymisoi())
        assertEquals(0, poistoRepository.findLahetettavat().size)
    }

    @Test
    fun `anonymisoitu merkinta ei nay listalla, laskureissa eika Solki-lahetysjonossa`() {
        tallenna(kaudenPaattymispaiva = umpeutunut)
        val sailyvaId =
            repository.tallenna(
                arvioija(
                    oid = arvioijaOid(2),
                    oikeudet = listOf(oikeus(Tutkintokieli.SWE, sailyva)),
                ),
                tanaan = tanaan,
            )

        anonymisoi()

        assertEquals(
            listOf(sailyvaId),
            repository.findForListView(YkiArvioijaParams(), tanaan).map { it.arvioijaId },
        )
        assertEquals(1, repository.countForListView(YkiArvioijaParams(), tanaan))
        assertEquals(1, repository.countAnonymisoimattomat())
        assertEquals(listOf(sailyvaId), repository.findAnonymisoimattomat().map { it.id!!.toInt() })
        assertEquals(listOf(sailyvaId), repository.findLahetettavat().map { it.id!!.toInt() })
    }

    @Test
    fun `samalla oppijanumerolla uudelleen lisatty arvioija palauttaa anonymisoidun merkinnan kausineen`() {
        val id = tallenna(kaudenPaattymispaiva = umpeutunut)
        val ensimmainenRekisterointipaiva = rivi(id)["arvioijan_ensimmainen_rekisterointipaiva"]
        anonymisoi()
        assertEquals(
            0,
            poistoRepository.poistaUudelleenLisattyjenIlmoitukset(),
            "anonymisoitu ei ole lisatty uudelleen",
        )
        assertEquals(1, poistoRepository.findLahetettavat().size)

        val palautettu = luoArvioija(kaudenAlkupaiva = tanaan).getOrNull()

        assertEquals(id, palautettu?.id?.toInt(), "sama merkinta palaa")
        assertNull(rivi(id)["anonymisoitu"])
        assertEquals("Kivinen-Testi", repository.findArvioijaById(id)?.sukunimi)
        assertEquals(
            listOf(umpeutunut, Arviointikausi.paattymispaiva(tanaan)),
            kausiRepository.findKaudet(id).map { it.paattymispaiva }.sortedBy { it },
            "vanha kausi palaa nakyviin",
        )
        assertEquals(ensimmainenRekisterointipaiva, rivi(id)["arvioijan_ensimmainen_rekisterointipaiva"])
        assertEquals(1, poistoRepository.poistaUudelleenLisattyjenIlmoitukset(), "lahtematon ilmoitus pudotetaan")
    }

    @Test
    fun `palautettavan merkinnan vanha kausi estaa paallekkaisen kauden`() {
        val id = tallenna(kaudenPaattymispaiva = umpeutunut)
        anonymisoi()

        val virhe = luoArvioija(kaudenAlkupaiva = umpeutunut).leftOrNull()

        assertTrue(virhe is YkiArvioijaError.Validointivirheet, "$virhe")
        assertNotNull(rivi(id)["anonymisoitu"], "merkinta jaa anonymisoiduksi")
    }

    @Test
    fun `hakemuksen kirjanpito sailyttaa anonymisoidun henkilon oppijanumeron`() {
        val anonymisoitavaId = tallenna(kaudenPaattymispaiva = umpeutunut)
        val sailyvaOid = arvioijaOid(2)
        val sailyvaId =
            repository.tallenna(
                arvioija(oid = sailyvaOid, oikeudet = listOf(oikeus(Tutkintokieli.SWE, sailyva))),
                tanaan = tanaan,
            )
        kirjaaHakemus("1.2.246.562.11.00000000001", oid, anonymisoitavaId)
        kirjaaHakemus("1.2.246.562.11.00000000002", sailyvaOid, sailyvaId)

        anonymisoi()

        assertEquals(
            mapOf(
                "1.2.246.562.11.00000000001" to oid.toString(),
                "1.2.246.562.11.00000000002" to sailyvaOid.toString(),
            ),
            jdbcTemplate
                .query("SELECT hakemus_oid, henkilo_oid FROM yki_arvioijahakemus") { rs, _ ->
                    rs.getString("hakemus_oid") to rs.getString("henkilo_oid")
                }.toMap(),
        )
    }

    @Test
    fun `henkilotietoja ei voi tyhjentaa merkitsematta merkintaa anonymisoiduksi`() {
        val id = tallenna(kaudenPaattymispaiva = sailyva)

        assertFailsWith<DataIntegrityViolationException> {
            jdbcTemplate.update("UPDATE yki_arvioija SET sukunimi = NULL WHERE id = ?", id)
        }
        assertFailsWith<DataIntegrityViolationException> {
            jdbcTemplate.update("UPDATE yki_arvioija SET anonymisoitu = now() WHERE id = ?", id)
        }
    }

    private fun luoArvioija(kaudenAlkupaiva: LocalDate): Either<YkiArvioijaError, YkiArvioijaEntity> =
        timeService.runWithFixedClock(hetki) {
            service.luoArvioija(
                TallennaArvioija(
                    arvioijaOid = oid,
                    sukunimi = "Kivinen-Testi",
                    etunimet = "Petro Testi",
                    sahkopostiosoite = null,
                    puhelinnumero = null,
                    katuosoite = "Katu 1",
                    postinumero = "00100",
                    postitoimipaikka = "HELSINKI",
                    kaudenAlkupaiva = kaudenAlkupaiva,
                    ashaNumero = null,
                    arviointioikeudet =
                        listOf(TallennaArvioija.Arviointioikeus(Tutkintokieli.FIN, setOf(Tutkintotaso.PT))),
                ),
                tekija = null,
            )
        }

    private fun kirjaaHakemus(
        hakemusOid: String,
        henkiloOid: Oid,
        arvioijaId: Int,
    ) {
        jdbcTemplate.update(
            "INSERT INTO yki_arvioijahakemus (hakemus_oid, henkilo_oid, tila, arvioija_id, kasitelty) " +
                "VALUES (?, ?, 'KASITELTY', ?, now())",
            hakemusOid,
            henkiloOid.toString(),
            arvioijaId,
        )
    }

    private fun tallenna(
        kaudenPaattymispaiva: LocalDate?,
        toinenOikeus: LocalDate? = null,
        passivoitu: OffsetDateTime? = null,
        ashaNumero: String? = null,
    ): Int {
        val arvioija =
            arvioija(
                oid = oid,
                sahkopostiosoite = "arvioija@example.com",
                oikeudet =
                    listOfNotNull(
                        oikeus(Tutkintokieli.FIN, kaudenPaattymispaiva, ashaNumero),
                        toinenOikeus?.let { oikeus(Tutkintokieli.SWE, it) },
                    ),
            )

        return repository.tallenna(
            arvioija.copy(tiedot = arvioija.tiedot.copy(passivoitu = passivoitu)),
            tanaan = tanaan,
        )
    }

    private fun oikeus(
        kieli: Tutkintokieli,
        paattyy: LocalDate?,
        ashaNumero: String? = null,
    ) = arviointioikeus(
        kieli = kieli,
        tasot = setOf(Tutkintotaso.PT),
        kaudenAlkupaiva = paattyy?.minusYears(5) ?: LocalDate.of(2010, 1, 1),
        kaudenPaattymispaiva = paattyy,
        ashaNumero = ashaNumero,
    )
}
