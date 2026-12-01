package fi.oph.kitu.yki.arvioijat

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.ilmoitukset.Ilmoitus
import fi.oph.kitu.ilmoitukset.Ilmoituskanava
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.EmptyRequest
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo
import fi.oph.kitu.util.defaultObjectMapper
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Instant
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@SpringBootTest
@Import(DBContainerConfiguration::class)
class MenehtyneidenArvioijienTarkistusTest(
    @param:Autowired private val repository: YkiArvioijaRepository,
    @param:Autowired private val oppijanumeroService: OppijanumeroService,
    @param:Autowired private val timeService: TestTimeService,
    @param:Autowired private val jdbc: JdbcTemplate,
) {
    private val hetki = Instant.parse("2026-06-01T09:00:00Z")
    private val tanaan = LocalDate.of(2026, 6, 1)

    private val elossa = henkilo("""{"passivoitu": false}""")
    private val kuollut = henkilo("""{"passivoitu": true, "kuolinpaiva": "2026-05-15"}""")
    private val passivoitu = henkilo("""{"passivoitu": true}""")

    private val ilmoitukset = mutableListOf<Ilmoitus>()
    private val kysytyt = mutableListOf<Oid>()

    @BeforeEach
    fun setup() {
        repository.deleteAll()
        ilmoitukset.clear()
        kysytyt.clear()
    }

    @Test
    fun `kuolinpaiva deserialisoituu ONR-vastauksesta`() {
        assertEquals(LocalDate.of(2026, 5, 15), kuollut.kuolinpaiva)
        assertEquals(Menehtymishavainto.KUOLLUT, Menehtymishavainto.of(kuollut))
        assertEquals(Menehtymishavainto.PASSIVOITU, Menehtymishavainto.of(passivoitu))
        assertEquals(null, Menehtymishavainto.of(elossa))
    }

    @Test
    fun `kuolleesta aktiivisesta arvioijasta lahetetaan ilmoitus linkkeineen`() {
        val id = tallenna(arvioijaOid(1), voimassa())

        val havaitut = tarkista(mapOf(arvioijaOid(1) to kuollut))

        assertEquals(listOf(MenehtynytArvioija(id, Menehtymishavainto.KUOLLUT)), havaitut)
        val ilmoitus = ilmoitukset.single()
        assertEquals("1 YKI-arvioija on passivoitu tai merkitty kuolleeksi oppijanumerorekisterissä", ilmoitus.otsikko)
        assertContains(
            ilmoitus.rivit,
            "• http://localhost:8080/kielitutkinnot/yki/arvioijat/$id – kuolinpäivä kirjattu",
        )
    }

    @Test
    fun `ilmoituksessa ei ole henkilotietoja`() {
        tallenna(arvioijaOid(1), voimassa())

        tarkista(mapOf(arvioijaOid(1) to kuollut))

        val teksti = ilmoitukset.single().sahkopostinTeksti()
        assertFalse(teksti.contains(arvioijaOid(1).toString()))
        assertFalse(teksti.contains("Testi"))
        assertFalse(teksti.contains("15.5."))
        assertFalse(teksti.contains("2026-05-15"))
    }

    @Test
    fun `ONRssa passivoidusta arvioijasta lahetetaan ilmoitus`() {
        val id = tallenna(arvioijaOid(1), voimassa())

        tarkista(mapOf(arvioijaOid(1) to passivoitu))

        assertContains(
            ilmoitukset.single().rivit,
            "• http://localhost:8080/kielitutkinnot/yki/arvioijat/$id – passivoitu oppijanumerorekisterissä",
        )
    }

    @Test
    fun `usea havainto lahtee yhtena ilmoituksena`() {
        tallenna(arvioijaOid(1), voimassa())
        tallenna(arvioijaOid(2), voimassa())
        tallenna(arvioijaOid(3), voimassa())

        tarkista(
            mapOf(arvioijaOid(1) to kuollut, arvioijaOid(2) to elossa, arvioijaOid(3) to passivoitu),
        )

        val ilmoitus = ilmoitukset.single()
        assertEquals("2 YKI-arvioijaa on passivoitu tai merkitty kuolleeksi oppijanumerorekisterissä", ilmoitus.otsikko)
        assertEquals(3, ilmoitus.rivit.size)
    }

    @Test
    fun `ilman havaintoja ei laheteta mitaan`() {
        tallenna(arvioijaOid(1), voimassa())

        assertTrue(tarkista(mapOf(arvioijaOid(1) to elossa)).isEmpty())
        assertTrue(ilmoitukset.isEmpty())
    }

    @Test
    fun `paattyneen kauden arvioijaa ei kysyta ONRsta`() {
        tallenna(
            arvioijaOid(1),
            arviointioikeus(kaudenAlkupaiva = tanaan.minusYears(5), kaudenPaattymispaiva = tanaan.minusDays(1)),
        )
        poistaKaudet()

        tarkista(mapOf(arvioijaOid(1) to kuollut))

        assertTrue(kysytyt.isEmpty())
        assertTrue(ilmoitukset.isEmpty())
    }

    @Test
    fun `kasitelty arvioija ei toistu seuraavassa ajossa`() {
        val id = tallenna(arvioijaOid(1), voimassa())
        tarkista(mapOf(arvioijaOid(1) to kuollut))
        assertEquals(1, ilmoitukset.size)

        jdbc.update("UPDATE yki_arviointioikeus SET kauden_paattymispaiva = ? WHERE arvioija_id = ?", tanaan, id)
        jdbc.update("UPDATE yki_arvioija_arviointikausi SET paattymispaiva = ? WHERE arvioija_id = ?", tanaan, id)

        tarkista(mapOf(arvioijaOid(1) to kuollut), hetki = hetki.plusSeconds(7 * 24 * 3600))

        assertEquals(1, ilmoitukset.size)
    }

    @Test
    fun `tulevan kauden arvioija tarkistetaan`() {
        tallenna(
            arvioijaOid(1),
            arviointioikeus(kaudenAlkupaiva = tanaan.plusMonths(1), kaudenPaattymispaiva = tanaan.plusYears(5)),
        )

        tarkista(mapOf(arvioijaOid(1) to kuollut))

        assertEquals(1, ilmoitukset.size)
    }

    @Test
    fun `vain projektiossa oleva arvioija tarkistetaan`() {
        tallenna(arvioijaOid(1), voimassa())
        poistaKaudet()

        tarkista(mapOf(arvioijaOid(1) to kuollut))

        assertEquals(1, ilmoitukset.size)
    }

    @Test
    fun `kausimasterin voimassa oleva kausi riittaa vaikka projektio on vanhentunut`() {
        val id =
            tallenna(
                arvioijaOid(1),
                arviointioikeus(kaudenAlkupaiva = tanaan.minusYears(5), kaudenPaattymispaiva = tanaan.minusDays(1)),
            )
        poistaKaudet()
        jdbc.update(
            "INSERT INTO yki_arvioija_arviointikausi (arvioija_id, alkupaiva, paattymispaiva) VALUES (?, ?, ?)",
            id,
            tanaan,
            tanaan.plusYears(5),
        )

        tarkista(mapOf(arvioijaOid(1) to kuollut))

        assertEquals(1, ilmoitukset.size)
    }

    @Test
    fun `ONRlle tuntematon arvioija ei tuota ilmoitusta`() {
        tallenna(arvioijaOid(1), voimassa())

        assertTrue(tarkista(emptyMap()).isEmpty())
        assertTrue(ilmoitukset.isEmpty())
    }

    @Test
    fun `erahausta puuttuva arvioija haetaan yksitellen`() {
        tallenna(arvioijaOid(1), voimassa())

        tarkista(emptyMap(), yksitellen = mapOf(arvioijaOid(1) to kuollut))

        assertEquals(1, ilmoitukset.size)
    }

    @Test
    fun `projektion rivi ei pida arvioijaa aktiivisena kun kausimasterin kaudet ovat paattyneet`() {
        val id = tallenna(arvioijaOid(1), voimassa())
        jdbc.update("DELETE FROM yki_arvioija_arviointikausi WHERE arvioija_id = ?", id)
        jdbc.update(
            "INSERT INTO yki_arvioija_arviointikausi (arvioija_id, alkupaiva, paattymispaiva) VALUES (?, ?, ?)",
            id,
            tanaan.minusYears(5),
            tanaan.minusDays(1),
        )

        tarkista(mapOf(arvioijaOid(1) to kuollut))

        assertTrue(kysytyt.isEmpty())
        assertTrue(ilmoitukset.isEmpty())
    }

    @Test
    fun `ONR-virhe kaataa ajon eika ilmoitusta laheteta`() {
        tallenna(arvioijaOid(1), voimassa())

        assertThrows<OppijanumeroException> { tarkista(null) }
        assertTrue(ilmoitukset.isEmpty())
    }

    @Test
    fun `pitka lista katkaistaan`() {
        val menehtyneet = (1..30).map { MenehtynytArvioija(it, Menehtymishavainto.KUOLLUT) }

        val ilmoitus = MenehtyneidenArvioijienTarkistus.menehtyneidenIlmoitus(menehtyneet)

        assertEquals(1 + MenehtyneidenArvioijienTarkistus.RIVEJA_ENINTAAN + 1, ilmoitus.rivit.size)
        assertEquals("…ja 5 muuta", ilmoitus.rivit.last())
    }

    private fun tarkista(
        onr: Map<Oid, OppijanumerorekisteriHenkilo>?,
        hetki: Instant = this.hetki,
        yksitellen: Map<Oid, OppijanumerorekisteriHenkilo> = emptyMap(),
    ): List<MenehtynytArvioija> {
        val stub =
            object : OppijanumeroService by oppijanumeroService {
                override fun getHenkilotByHenkiloOids(
                    henkiloOids: Collection<Oid>,
                ): Either<OppijanumeroException, Map<Oid, OppijanumerorekisteriHenkilo>> {
                    kysytyt += henkiloOids
                    return onr?.filterKeys { it in henkiloOids }?.right()
                        ?: OppijanumeroException.NullResponse(EmptyRequest()).left()
                }

                override fun getHenkiloByHenkiloOid(
                    henkiloOid: Oid,
                ): Either<OppijanumeroException, OppijanumerorekisteriHenkilo> =
                    yksitellen[henkiloOid]?.right() ?: oppijanumeroService.getHenkiloByHenkiloOid(henkiloOid)
            }
        val kanava =
            object : Ilmoituskanava {
                override fun laheta(ilmoitus: Ilmoitus) {
                    ilmoitukset += ilmoitus
                }
            }
        val tarkistus = MenehtyneidenArvioijienTarkistus(repository, stub, kanava, timeService)
        return timeService.runWithFixedClock(hetki) { tarkistus.tarkista() }
    }

    private fun tallenna(
        oid: Oid,
        oikeus: YkiArviointioikeusEntity,
    ): Int = repository.tallenna(arvioija(oid = oid, oikeudet = listOf(oikeus)))

    private fun voimassa() =
        arviointioikeus(kaudenAlkupaiva = tanaan.minusYears(1), kaudenPaattymispaiva = tanaan.plusYears(4))

    private fun poistaKaudet() {
        jdbc.update("DELETE FROM yki_arvioija_arviointikausi")
    }

    private fun henkilo(json: String): OppijanumerorekisteriHenkilo =
        defaultObjectMapper.readValue(json, OppijanumerorekisteriHenkilo::class.java)
}
