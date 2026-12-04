package fi.oph.kitu.kotoutumiskoulutus.suoritukset

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.EmptyRequest
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo
import fi.oph.kitu.util.defaultObjectMapper
import fi.oph.kitu.util.result.getOrThrow
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals

@SpringBootTest
@Import(DBContainerConfiguration::class)
class KotoOppijanumeroLinkitystenPaivitysTest(
    @param:Autowired private val suoritusRepository: KielitestiSuoritusRepository,
    @param:Autowired private val linkitysRepository: KotoOppijanumeroLinkitysRepository,
    @param:Autowired private val oppijanumeroService: OppijanumeroService,
) {
    private val master = Oid.parse("1.2.246.562.24.20281155246").getOrThrow()
    private val linkitetty = Oid.parse("1.2.246.562.24.59267607404").getOrThrow()
    private val onrinTuntematon = Oid.parse("1.2.246.562.24.33342764709").getOrThrow()

    private val kysytyt = mutableListOf<Oid>()

    @BeforeEach
    @AfterEach
    fun tyhjenna() {
        suoritusRepository.deleteAll()
        linkitysRepository.korvaa(emptyMap())
        kysytyt.clear()
    }

    @Test
    fun `linkitys tallennetaan vain oppijanumerolle jonka master on toinen`() {
        tallenna(master, kurssiId = 1)
        tallenna(linkitetty, kurssiId = 2)
        tallenna(onrinTuntematon, kurssiId = 3)
        tallenna(null, kurssiId = 4)

        val paivitetyt = paivitys(mapOf(master to henkilo(master), linkitetty to henkilo(master))).paivita()

        assertEquals(mapOf(linkitetty to master), paivitetyt)
        assertEquals(mapOf(linkitetty to master), linkitysRepository.findAll())
        assertEquals(setOf(master, linkitetty, onrinTuntematon), kysytyt.toSet())
    }

    @Test
    fun `purettu linkitys poistuu`() {
        tallenna(linkitetty, kurssiId = 1)
        linkitysRepository.korvaa(mapOf(linkitetty to master))

        paivitys(mapOf(linkitetty to henkilo(linkitetty))).paivita()

        assertEquals(emptyMap(), linkitysRepository.findAll())
    }

    @Test
    fun `oppijanumerorekisterin virhe kaataa ajon eika muuta linkityksia`() {
        tallenna(linkitetty, kurssiId = 1)
        linkitysRepository.korvaa(mapOf(linkitetty to master))

        assertThrows<OppijanumeroException> { paivitys(onr = null).paivita() }

        assertEquals(mapOf(linkitetty to master), linkitysRepository.findAll())
    }

    private fun paivitys(onr: Map<Oid, OppijanumerorekisteriHenkilo>?) =
        KotoOppijanumeroLinkitystenPaivitys(
            linkitysRepository,
            object : OppijanumeroService by oppijanumeroService {
                override fun getHenkilotByHenkiloOids(
                    henkiloOids: Collection<Oid>,
                ): Either<OppijanumeroException, Map<Oid, OppijanumerorekisteriHenkilo>> {
                    kysytyt += henkiloOids
                    return onr?.filterKeys { it in henkiloOids }?.right()
                        ?: OppijanumeroException.NullResponse(EmptyRequest()).left()
                }
            },
        )

    private fun henkilo(oid: Oid): OppijanumerorekisteriHenkilo =
        defaultObjectMapper.readValue("""{"oidHenkilo": "$oid"}""", OppijanumerorekisteriHenkilo::class.java)

    private fun tallenna(
        oppijanumero: Oid?,
        kurssiId: Int,
    ) = suoritusRepository.save(
        KielitestiSuoritus(
            etunimet = "Raija Testi",
            sukunimi = "Öhman-Testi",
            kutsumanimi = "Raija",
            oppijanumero = oppijanumero,
            email = "raija@example.com",
            suoritusaika = if (oppijanumero == null) null else Instant.parse("2025-01-15T10:00:00Z"),
            oppilaitosOid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
            opettajanEmail = "ope@example.com",
            kurssiId = kurssiId,
            kurssi = "Kurssi $kurssiId",
            luetunYmmartaminen = null,
            kuullunYmmartaminen = null,
            puhe = null,
            kirjoittaminen = null,
            testikieli = null,
            tehtavapaketti = null,
            completed = oppijanumero != null,
        ),
    )
}
