package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.VIRKAILIJAN_OID
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.tiedontuontischema.Henkilo
import fi.oph.kitu.tiedontuontischema.Henkilosuoritus
import fi.oph.kitu.tiedontuontischema.Lahdejarjestelma
import fi.oph.kitu.tiedontuontischema.LahdejarjestelmanTunniste
import fi.oph.kitu.tiedontuontischema.YkiJarjestaja
import fi.oph.kitu.tiedontuontischema.YkiOsa
import fi.oph.kitu.tiedontuontischema.YkiSuoritus
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Arviointitila
import fi.oph.kitu.yki.Sukupuoli
import fi.oph.kitu.yki.TutkinnonOsa
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import fi.oph.kitu.yki.YkiApiController
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Instant
import java.time.LocalDate
import kotlin.test.assertEquals

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiOppijanumeronKorjausIngestTest(
    @param:Autowired private val suoritusRepository: YkiSuoritusRepository,
    @param:Autowired private val korjausRepository: YkiOppijanumeronKorjausRepository,
    @param:Autowired private val poistettuRepository: YkiPoistettuOppijanumeroRepository,
    @param:Autowired private val ykiApiController: YkiApiController,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
) {
    private val solkiId = 1002
    private val solkinOid = oid("1.2.246.562.24.10691606777")
    private val korjattuOid = oid("1.2.246.562.24.74064782358")

    @BeforeEach
    fun valmistele() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
    }

    @AfterEach
    fun siivoa() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
    }

    @Test
    fun `alkuperaisella oppijanumerolla saapuva push ei kumoa korjausta`() {
        ykiApiController.postHenkilosuoritus(push(solkinOid))
        korjaa()

        ykiApiController.postHenkilosuoritus(push(solkinOid))

        assertEquals(2, versiomaara())
        val viimeisin = viimeisin()
        assertEquals(korjattuOid, viimeisin.suorittajanOID)
        assertEquals("Vesala-Testi", viimeisin.sukunimi)
        assertEquals(Sukupuoli.N, viimeisin.sukupuoli)
        assertEquals("FIN", viimeisin.kansalaisuus)
    }

    @Test
    fun `muulla oppijanumerolla saapuva push tallennetaan sellaisenaan`() {
        ykiApiController.postHenkilosuoritus(push(solkinOid))
        korjaa()
        val kolmas = oid("1.2.246.562.24.59267607404")

        ykiApiController.postHenkilosuoritus(push(kolmas))

        assertEquals(3, versiomaara())
        val viimeisin = viimeisin()
        assertEquals(kolmas, viimeisin.suorittajanOID)
        assertEquals("Aalto", viimeisin.sukunimi)
        assertEquals("EST", viimeisin.kansalaisuus)
    }

    @Test
    fun `poistetulla oppijanumerolla saapuva push jaa ilman oppijanumeroa eika tee uutta versiota`() {
        ykiApiController.postHenkilosuoritus(push(solkinOid))
        poistaOppijanumero()

        ykiApiController.postHenkilosuoritus(push(solkinOid))

        assertEquals(1, versiomaara())
        assertEquals(null, viimeisin().suorittajanOID)
        assertEquals(emptyList(), suoritusRepository.findKoskeenLahettamattomatSuoritukset().toList())
    }

    @Test
    fun `poiston jalkeen muulla oppijanumerolla saapuva push tallennetaan`() {
        ykiApiController.postHenkilosuoritus(push(solkinOid))
        poistaOppijanumero()

        ykiApiController.postHenkilosuoritus(push(korjattuOid))

        assertEquals(2, versiomaara())
        assertEquals(korjattuOid, viimeisin().suorittajanOID)
    }

    private fun poistaOppijanumero() {
        suoritusRepository.poistaOppijanumero(solkiId, solkinOid)
        poistettuRepository.tallennaPoistettu(solkiId, solkinOid, Instant.now())
    }

    private fun korjaa() {
        val alkuperainen = viimeisin()
        val korjaus =
            OppijanumeronKorjaus(
                solkiId = solkiId,
                alkuperainenOid = alkuperainen.suorittajanOID,
                korjattuOid = korjattuOid,
                sukunimi = "Vesala-Testi",
                etunimet = "Fanni Testi",
                hetu = "010100A9846",
                sukupuoli = Sukupuoli.N,
                kansalaisuus = "FIN",
                korjattu = Instant.parse("2026-12-18T10:00:00Z"),
                korjaajaOid = oid(VIRKAILIJAN_OID),
            )
        korjausRepository.tallenna(korjaus)
        suoritusRepository.save(
            korjaus.sovella(alkuperainen).copy(id = null, lastModified = Instant.now()),
            updateOnConflict = false,
            forceWrite = true,
        )
    }

    private fun viimeisin() = suoritusRepository.findLatestBySolkiIds(listOf(solkiId)).single()

    private fun versiomaara(): Int =
        jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM yki_suoritus WHERE solki_id = ?",
            Int::class.javaObjectType,
            solkiId,
        )!!

    private fun push(oppijanumero: Oid) =
        Henkilosuoritus(
            henkilo =
                Henkilo(
                    oid = oppijanumero,
                    etunimet = "Eeli Heikki",
                    sukunimi = "Aalto",
                    hetu = "010180-9026",
                    sukupuoli = Sukupuoli.N,
                    kansalaisuus = "EST",
                    katuosoite = "Testikuja 1",
                    postinumero = "12345",
                    postitoimipaikka = "Testilä",
                    email = "eeli@email.com",
                ),
            suoritus =
                YkiSuoritus(
                    tutkintotaso = Tutkintotaso.KT,
                    kieli = Tutkintokieli.FIN,
                    todistuskieli = Todistuskieli.FIN,
                    jarjestaja =
                        YkiJarjestaja(
                            oid = oid("1.2.246.562.10.14893989377"),
                            nimi = "Soveltavan kielentutkimuksen keskus",
                        ),
                    tutkintopaiva = LocalDate.of(2020, 1, 1),
                    arviointipaiva = LocalDate.of(2020, 2, 1),
                    arviointitila = Arviointitila.ARVIOITU,
                    osat =
                        listOf(
                            YkiOsa(tyyppi = TutkinnonOsa.puheenYmmartaminen, arvosana = 3),
                            YkiOsa(tyyppi = TutkinnonOsa.puhuminen, arvosana = 3),
                            YkiOsa(tyyppi = TutkinnonOsa.kirjoittaminen, arvosana = 3),
                            YkiOsa(tyyppi = TutkinnonOsa.tekstinYmmartaminen, arvosana = 3),
                        ),
                    lahdejarjestelmanId = LahdejarjestelmanTunniste(solkiId.toString(), Lahdejarjestelma.Solki),
                ),
        )

    private fun oid(arvo: String): Oid = Oid.parse(arvo).getOrThrow()
}
