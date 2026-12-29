package fi.oph.kitu.yki.arvioijat.hakemus

import arrow.core.nonEmptyListOf
import fi.oph.kitu.ataru.SiirtoHakemus
import fi.oph.kitu.util.defaultObjectMapper
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso.KT
import fi.oph.kitu.yki.Tutkintotaso.PT
import fi.oph.kitu.yki.Tutkintotaso.YT
import fi.oph.kitu.yki.arvioijat.TallennaArvioija
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemuksenVirhetyyppi.EI_KIELIA
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemuksenVirhetyyppi.KIELELTA_PUUTTUU_TASO
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemuksenVirhetyyppi.TUNTEMATON_VAIHTOEHTO
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemuksenVirhetyyppi.VAARA_TIETOTYYPPI
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusLomake.Kielivaihtoehto
import org.springframework.boot.context.properties.bind.Binder
import org.springframework.boot.context.properties.source.ConfigurationPropertySource
import org.springframework.boot.env.YamlPropertySourceLoader
import org.springframework.core.io.ByteArrayResource
import org.springframework.core.io.ClassPathResource
import org.springframework.core.io.support.PropertiesLoaderUtils
import tools.jackson.databind.JsonNode
import kotlin.test.Test
import kotlin.test.assertEquals

class ArvioijahakemusLomakeTest {
    private val kielet = "a886d639-ef13-4442-9b0f-f0818c849450"
    private val suomenTasot = "a9d6663d-c51a-4617-99eb-efdce2e84df0"
    private val englanninTasot = "4afba75d-809a-492e-89bb-bd25bb5de9ff"

    private val tasot = mapOf("0" to setOf(PT), "1" to setOf(KT), "2" to setOf(YT))

    private val lomake =
        ArvioijahakemusLomake(
            lomakkeenAvain = "lomake",
            kielikysymys = kielet,
            kielet =
                mapOf(
                    "0" to Kielivaihtoehto(Tutkintokieli.FIN, suomenTasot, tasot),
                    "4" to Kielivaihtoehto(Tutkintokieli.ENG, englanninTasot, tasot),
                ),
        )

    private fun hakemus(vararg vastaukset: Pair<String, Any?>) =
        SiirtoHakemus(
            hakemusOid = "1.2.246.562.11.1",
            personOid = "1.2.246.562.24.59267607404",
            keyValues = vastaukset.associate { (avain, arvo) -> avain to json(arvo) },
        )

    private fun json(arvo: Any?): JsonNode = defaultObjectMapper.valueToTree(arvo)

    private fun virhe(
        tyyppi: ArvioijahakemuksenVirhetyyppi,
        kentta: String,
        arvo: Any? = null,
    ) = ArvioijahakemuksenVirhe(tyyppi, kentta, arvo?.let(::json))

    private fun binder(yaml: String) =
        Binder(
            YamlPropertySourceLoader()
                .load("lomake", ByteArrayResource(yaml.toByteArray()))
                .map { ConfigurationPropertySource.from(it)!! },
        )

    @Test
    fun `jokainen kieli saa omat tasonsa`() {
        val tulos =
            lomake
                .kartoita(
                    hakemus(
                        "${kielet}_4" to "4",
                        "${englanninTasot}_2" to "2",
                        "${kielet}_0" to "0",
                        "${suomenTasot}_0" to "0",
                        "${suomenTasot}_1" to "1",
                        "${suomenTasot}_2" to "2",
                        "address" to "Katu 1",
                        "email" to "a@b.fi",
                        "phone" to "040 123 4567",
                    ),
                ).getOrNull()!!

        assertEquals(
            listOf(
                TallennaArvioija.Arviointioikeus(Tutkintokieli.ENG, setOf(YT)),
                TallennaArvioija.Arviointioikeus(Tutkintokieli.FIN, setOf(PT, KT, YT)),
            ),
            tulos.arviointioikeudet,
        )
        assertEquals("Katu 1", tulos.katuosoite)
        assertEquals("a@b.fi", tulos.sahkopostiosoite)
        assertEquals("040 123 4567", tulos.puhelinnumero)
        assertEquals(null, tulos.postinumero)
    }

    @Test
    fun `asetuksista puuttuva kieli tai taso on virhe`() {
        assertEquals(
            nonEmptyListOf(virhe(TUNTEMATON_VAIHTOEHTO, "${kielet}_11", "11")),
            lomake
                .kartoita(hakemus("${kielet}_11" to "11", "${kielet}_0" to "0", "${suomenTasot}_0" to "0"))
                .leftOrNull(),
        )
        assertEquals(
            nonEmptyListOf(
                virhe(TUNTEMATON_VAIHTOEHTO, "${suomenTasot}_3", "3"),
                virhe(KIELELTA_PUUTTUU_TASO, suomenTasot),
            ),
            lomake.kartoita(hakemus("${kielet}_0" to "0", "${suomenTasot}_3" to "3")).leftOrNull(),
        )
        assertEquals(
            nonEmptyListOf(
                virhe(TUNTEMATON_VAIHTOEHTO, "${suomenTasot}_group0_0", "0"),
                virhe(KIELELTA_PUUTTUU_TASO, suomenTasot),
            ),
            lomake.kartoita(hakemus("${kielet}_0" to "0", "${suomenTasot}_group0_0" to "0")).leftOrNull(),
        )
    }

    @Test
    fun `muiden kysymysten vastaukset ohitetaan`() {
        val tulos =
            lomake.kartoita(
                hakemus(
                    "${kielet}_0" to "0",
                    "${suomenTasot}_2" to "2",
                    "aed87e9e-7cbf-43d1-a96c-97697c06b43d" to "0",
                    "9d16eb91-ed15-4e26-84f0-41d0ff7cbcff_2" to "2",
                ),
            )

        assertEquals(
            listOf(TallennaArvioija.Arviointioikeus(Tutkintokieli.FIN, setOf(YT))),
            tulos.getOrNull()?.arviointioikeudet,
        )
    }

    @Test
    fun `kieli ilman tasoa ja hakemus ilman kielia on virhe`() {
        assertEquals(
            nonEmptyListOf(virhe(KIELELTA_PUUTTUU_TASO, englanninTasot)),
            lomake
                .kartoita(hakemus("${kielet}_0" to "0", "${suomenTasot}_0" to "0", "${kielet}_4" to "4"))
                .leftOrNull(),
        )
        assertEquals(
            nonEmptyListOf(virhe(EI_KIELIA, kielet)),
            lomake.kartoita(hakemus("${suomenTasot}_0" to "0")).leftOrNull(),
        )
    }

    @Test
    fun `kaikki virheet kerataan yhteen`() {
        assertEquals(
            nonEmptyListOf(
                virhe(TUNTEMATON_VAIHTOEHTO, "${kielet}_11", "11"),
                virhe(KIELELTA_PUUTTUU_TASO, englanninTasot),
                virhe(VAARA_TIETOTYYPPI, "email", listOf("a@b.fi", "c@d.fi")),
            ),
            lomake
                .kartoita(hakemus("${kielet}_11" to "11", "${kielet}_4" to "4", "email" to listOf("a@b.fi", "c@d.fi")))
                .leftOrNull(),
        )
    }

    @Test
    fun `yhteystiedoksi kelpaa vain teksti`() {
        val kieli = arrayOf("${kielet}_0" to "0", "${suomenTasot}_0" to "0")

        assertEquals(
            nonEmptyListOf(
                virhe(VAARA_TIETOTYYPPI, "email", mapOf("osoite" to "a@b.fi")),
                virhe(VAARA_TIETOTYYPPI, "address", listOf("Katu 1")),
                virhe(VAARA_TIETOTYYPPI, "postal-code", 100),
            ),
            lomake
                .kartoita(
                    hakemus(
                        *kieli,
                        "email" to mapOf("osoite" to "a@b.fi"),
                        "address" to listOf("Katu 1"),
                        "postal-code" to 100,
                    ),
                ).leftOrNull(),
        )

        val tyhjat = lomake.kartoita(hakemus(*kieli, "email" to null, "address" to "  ")).getOrNull()!!
        assertEquals(null, tyhjat.sahkopostiosoite)
        assertEquals(null, tyhjat.katuosoite)
        assertEquals(null, tyhjat.postinumero)
    }

    @Test
    fun `puutteet kertoo puuttuvat asetukset ja vanhentuneet kielet`() {
        assertEquals(emptyList(), lomake.puutteet())
        assertEquals(listOf("lomakkeenAvain", "kielikysymys", "kielet"), ArvioijahakemusLomake().puutteet())

        val puutteellinen =
            ArvioijahakemusLomake(
                lomakkeenAvain = "lomake",
                kielikysymys = kielet,
                kielet =
                    mapOf(
                        "1" to Kielivaihtoehto(),
                        "2" to Kielivaihtoehto(Tutkintokieli.SWE10, "tasot", mapOf("0" to emptySet())),
                    ),
            )
        assertEquals(
            listOf(
                "kielet[1].kieli",
                "kielet[1].tasokysymys",
                "kielet[1].tasot",
                "kielet[2]: vanhentunut kieli SWE10",
                "kielet[2].tasot[0]",
            ),
            puutteellinen.puutteet(),
        )
    }

    @Test
    fun `sisakkainen yaml sitoutuu lomakkeeksi`() {
        val sidottu =
            binder(
                """
                kitu.ataru.arvioijahakemus:
                  lomakkeenAvain: lomake
                  kielikysymys: $kielet
                  kielet:
                    "4": { kieli: eng, tasokysymys: $englanninTasot, tasot: { "1": [PT, KT], "0": [YT] } }
                  kentat:
                    sahkoposti: oma-email
                """.trimIndent(),
            ).bind("kitu.ataru.arvioijahakemus", ArvioijahakemusLomake::class.java).get()

        assertEquals("lomake", sidottu.lomakkeenAvain)
        val englanti = sidottu.kielet.getValue("4")
        assertEquals(Tutkintokieli.ENG, englanti.kieli)
        assertEquals(mapOf("1" to setOf(PT, KT), "0" to setOf(YT)), englanti.tasot)
        assertEquals("oma-email", sidottu.kentat.sahkoposti)
        assertEquals("address", sidottu.kentat.katuosoite)
    }

    @Test
    fun `jokaisen ympariston lomakekartoitus sitoutuu ehjana`() {
        val profiilit =
            YamlPropertySourceLoader()
                .load("arvioijahakemuslomake", ClassPathResource("arvioijahakemuslomake.yml"))
                .mapNotNull { dokumentti ->
                    val profiili = dokumentti.getProperty("spring.config.activate.on-profile")?.toString()
                    profiili?.also {
                        val sidottu =
                            Binder(ConfigurationPropertySource.from(dokumentti)!!)
                                .bind("kitu.ataru.arvioijahakemus", ArvioijahakemusLomake::class.java)
                                .get()
                        assertEquals(emptyList(), sidottu.puutteet(), it)
                    }
                }

        assertEquals(listOf("e2e | local-opintopolku", "qa | prod"), profiilit)
    }

    @Test
    fun `jokaisella ymparistolla jossa ataru on kaytossa on lomakekartoitus`() {
        val kartoitetut =
            YamlPropertySourceLoader()
                .load("arvioijahakemuslomake", ClassPathResource("arvioijahakemuslomake.yml"))
                .mapNotNull { it.getProperty("spring.config.activate.on-profile")?.toString() }
                .flatMap { it.split("|") }
                .map { it.trim() }
        val ataruKaytossa =
            listOf("untuva", "qa", "prod").filter {
                PropertiesLoaderUtils
                    .loadProperties(ClassPathResource("application-$it.properties"))
                    .getProperty("kitu.ataru.service.url")
                    .orEmpty()
                    .isNotBlank()
            }

        assertEquals(emptyList(), ataruKaytossa - kartoitetut.toSet(), "lomakekartoitus puuttuu")
    }

    @Test
    fun `atarusta haetaan vain kasitellyt kielitaitovaatimuksen tayttavat passivoimattomat hakemukset`() {
        val tilat = defaultObjectMapper.valueToTree<JsonNode>(ArvioijahakemusKriteeri.atarunTilat)

        assertEquals(listOf("processed"), tilat["processing-states-to-include"].values().map { it.asString() })
        assertEquals(false, tilat["filters"]["active-status"]["passive"].asBoolean())
        assertEquals(
            mapOf("unreviewed" to false, "fulfilled" to true, "unfulfilled" to false),
            tilat["filters"]["language-requirement"].properties().associate { it.key to it.value.asBoolean() },
        )
        assertEquals(null, tilat["filters"]["eligibility-state"])
        assertEquals(true, tilat["filters"]["only-ssn"]["without-ssn"].asBoolean(), "perussuodattimet sailyvat")
    }

    @Test
    fun `koulutettaviksi haetaan kasittelyssa olevat kielitaitovaatimuksen tayttavat hakemukset`() {
        val tilat = defaultObjectMapper.valueToTree<JsonNode>(ArvioijahakemusKriteeri.koulutettavienTilat)

        assertEquals(listOf("processing"), tilat["processing-states-to-include"].values().map { it.asString() })
        assertEquals(
            defaultObjectMapper.valueToTree<JsonNode>(ArvioijahakemusKriteeri.atarunTilat)["filters"],
            tilat["filters"],
        )
    }
}
