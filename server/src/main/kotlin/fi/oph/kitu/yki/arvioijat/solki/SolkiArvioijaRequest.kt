package fi.oph.kitu.yki.arvioijat.solki

import com.fasterxml.jackson.annotation.JsonFormat
import com.fasterxml.jackson.annotation.JsonInclude
import fi.oph.kitu.tietosisalto.Kuvaus
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import fi.oph.kitu.yki.arvioijat.ArvioijanEsitaytto
import fi.oph.kitu.yki.arvioijat.YkiArvioijaEntity
import fi.oph.kitu.yki.arvioijat.YkiArviointikausiEntity
import fi.oph.kitu.yki.arvioijat.hakemus.Arvioijahakemus
import java.time.LocalDate
import java.time.OffsetDateTime

/**
 * Kenttajoukko vastaa poistunutta CSV-tuontia, jotta Solkille ei synny kartoitustyota (suunnitelma
 * §5.1). Henkilotunnusta ei laheteta 1.1.2026 lainmuutoksen takia.
 *
 * [syntymapaiva] on ainoa kentta jota CSV:ssa ei ollut: Solki johti sen henkilotunnuksesta, joten
 * hetun poisto vei silta pohjan. Kitu ei sailyta sita vaan hakee sen ONR:sta lahetyshetkella.
 */
data class SolkiArvioijaRequest(
    @Kuvaus("Arvioijan oppijanumero")
    val arvioijaOid: String,
    @Kuvaus("Hetki, jona arvioijan tietoja on viimeksi muutettu Kielitutkintorekisterissä")
    @param:JsonFormat(shape = JsonFormat.Shape.STRING)
    val versio: OffsetDateTime?,
    @Kuvaus(
        "Arvioijan tila",
        lisatieto =
            "ARVIOIJA on rekisteriin merkitty arvioija. KOULUTETTAVA on henkilö, jolla ei vielä ole " +
                "arviointioikeutta, mutta joka viedään Solkiin arvioijakoulutusta varten.",
    )
    val tila: Tila,
    @Kuvaus("Arvioijan sukunimi")
    val sukunimi: String,
    @Kuvaus("Arvioijan etunimet")
    val etunimet: String,
    /** Muista kentista poiketen jatetaan pois kokonaan kun tietoa ei ole, ks. [of]. */
    @Kuvaus("Arvioijan syntymäpäivä, joka haetaan oppijanumerorekisteristä lähetyshetkellä")
    @param:JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
    @get:JsonInclude(JsonInclude.Include.NON_NULL)
    val syntymapaiva: LocalDate?,
    @Kuvaus("Arvioijan sähköpostiosoite")
    val sahkopostiosoite: String?,
    @Kuvaus("Arvioijan katuosoite")
    val katuosoite: String,
    @Kuvaus("Arvioijan postinumero")
    val postinumero: String,
    @Kuvaus("Arvioijan postitoimipaikka")
    val postitoimipaikka: String,
    @Kuvaus("Päivä, jona arvioija on ensimmäisen kerran merkitty arvioijarekisteriin")
    @param:JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
    val ensimmainenRekisterointipaiva: LocalDate?,
    @Kuvaus(
        "Arvioijan arviointikaudet",
        lisatieto =
            "Lähetyksessä ovat aina arvioijan kaikki kaudet: päättyneet, voimassa olevat ja tulevat. " +
                "Arvioijalla voi olla samaan aikaan voimassa useampi kausi eri kielille. Tyhjä, jos " +
                "arvioijalla on arviointioikeus vain käytöstä poistuneeseen kieleen.",
    )
    val arviointikaudet: List<Arviointikausi>,
) {
    enum class Tila {
        ARVIOIJA,
        KOULUTETTAVA,
        POISTETTU,
    }

    /**
     * Kauden voimassaoloa (aktiivinen, passivoitu) ei laheteta: se vanhenee kauden umpeutuessa,
     * joten vastaanottaja johtaa sen kauden paivista. Paattymispaiva on inklusiivinen eli kauden
     * viimeinen voimassaolopaiva.
     */
    data class Arviointikausi(
        @Kuvaus(
            "Arviointikauden tunniste Kielitutkintorekisterissä",
            lisatieto =
                "Tunniste pysyy samana, kun kautta muokataan. Tyhjä, jos kautta ei ole tallennettu " +
                    "Kielitutkintorekisterissä.",
        )
        val id: Int?,
        @Kuvaus("Arviointikauden ensimmäinen voimassaolopäivä", lisatieto = "Tyhjä koulutettavalla.")
        @param:JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
        val alkupaiva: LocalDate?,
        @Kuvaus("Arviointikauden viimeinen voimassaolopäivä", lisatieto = "Tyhjä koulutettavalla.")
        @param:JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd")
        val paattymispaiva: LocalDate?,
        @Kuvaus("Onko arviointikausi jatkoa arvioijan aiemmalle kaudelle")
        val jatkorekisterointi: Boolean,
        @Kuvaus("Arviointikauden arviointioikeudet", lisatieto = "Jokaisesta kielestä on oma arviointioikeutensa.")
        val arviointioikeudet: List<Arviointioikeus>,
    )

    data class Arviointioikeus(
        @Kuvaus(
            "Arviointioikeuden tunniste Kielitutkintorekisterissä",
            lisatieto =
                "Tunniste pysyy samana, kun arviointioikeuden tasoja muokataan. Tyhjä, jos kautta ei ole " +
                    "tallennettu Kielitutkintorekisterissä.",
        )
        val id: Int?,
        @Kuvaus("Kieli, jonka tutkintoja arvioija saa arvioida")
        val kieli: Tutkintokieli,
        @Kuvaus("Tutkintotasot, joita arvioija saa arvioida tällä kielellä")
        val tasot: List<Tutkintotaso>,
    )

    companion object {
        /**
         * @param syntymaaika ONR:sta lahetyshetkella. Tyhja vain jos ONR:ssakaan ei ole tietoa;
         *   ONR-katko on eri asia eika saa paatya tanne, ks. [SolkiArvioijaServiceImpl].
         * @param kaudet arvioijan tallennetut kaudet, joista sanoman kaudet kootaan.
         */
        fun of(
            arvioija: YkiArvioijaEntity,
            syntymaaika: LocalDate?,
            kaudet: List<YkiArviointikausiEntity> = emptyList(),
        ): SolkiArvioijaRequest =
            SolkiArvioijaRequest(
                arvioijaOid = arvioija.arvioijaOid.toString(),
                versio = arvioija.muokattu,
                tila = Tila.ARVIOIJA,
                sukunimi = arvioija.sukunimi,
                etunimet = arvioija.etunimet,
                syntymapaiva = syntymaaika,
                sahkopostiosoite = arvioija.sahkopostiosoite,
                katuosoite = arvioija.katuosoite,
                postinumero = arvioija.postinumero,
                postitoimipaikka = arvioija.postitoimipaikka,
                ensimmainenRekisterointipaiva = ensimmainenRekisterointipaiva(arvioija, kaudet),
                arviointikaudet = arviointikaudet(arvioija, kaudet),
            )

        /**
         * Hakija, jolla ei viela ole arviointioikeutta: yksi paivaton ja tunnisteeton kausi, jonka
         * arviointioikeudet ovat hakemuksen kielet ja tasot. Yhteystiedoissa hakemus voittaa ONR:n.
         */
        fun koulutettava(
            henkilo: ArvioijanEsitaytto,
            hakemus: Arvioijahakemus,
            versio: OffsetDateTime?,
        ): SolkiArvioijaRequest =
            SolkiArvioijaRequest(
                arvioijaOid = henkilo.arvioijaOid.toString(),
                versio = versio,
                tila = Tila.KOULUTETTAVA,
                sukunimi = henkilo.sukunimi,
                etunimet = henkilo.etunimet,
                syntymapaiva = henkilo.syntymaaika,
                sahkopostiosoite = hakemus.sahkopostiosoite ?: henkilo.sahkopostiosoite,
                katuosoite = (hakemus.katuosoite ?: henkilo.katuosoite).orEmpty(),
                postinumero = (hakemus.postinumero ?: henkilo.postinumero).orEmpty(),
                postitoimipaikka = (hakemus.postitoimipaikka ?: henkilo.postitoimipaikka).orEmpty(),
                ensimmainenRekisterointipaiva = null,
                arviointikaudet =
                    listOf(
                        Arviointikausi(
                            id = null,
                            alkupaiva = null,
                            paattymispaiva = null,
                            jatkorekisterointi = false,
                            arviointioikeudet =
                                hakemus.arviointioikeudet
                                    .filterNot { it.kieli.isLegacy() }
                                    .sortedBy { it.kieli }
                                    .map { Arviointioikeus(id = null, kieli = it.kieli, tasot = it.tasot.sorted()) },
                        ),
                    ),
            )

        private fun ensimmainenRekisterointipaiva(
            arvioija: YkiArvioijaEntity,
            kaudet: List<YkiArviointikausiEntity>,
        ): LocalDate? =
            listOfNotNull(arvioija.arvioijanEnsimmainenRekisterointipaiva, kaudet.minOfOrNull { it.alkupaiva })
                .minOrNull()

        /**
         * Vanhentuneita kielia ei laheteta, eika kautta, jolla on vain niita. Ennen alkuaan
         * paattyva kausi on passivoinnissa katkaistu tuleva kausi, joka ei ole koskaan ollut voimassa.
         */
        private fun arviointikaudet(
            arvioija: YkiArvioijaEntity,
            kaudet: List<YkiArviointikausiEntity>,
        ): List<Arviointikausi> {
            val ensimmainen = ensimmainenRekisterointipaiva(arvioija, kaudet)
            return kaudet
                .filterNot { it.paattymispaiva?.isBefore(it.alkupaiva) == true }
                .map { kausi -> kausi.copy(oikeudet = kausi.oikeudet.filterNot { it.kieli.isLegacy() }) }
                .filter { it.oikeudet.isNotEmpty() }
                .sortedWith(compareBy({ it.alkupaiva }, { it.id?.toInt() }))
                .map { kausi ->
                    Arviointikausi(
                        id = kausi.id?.toInt(),
                        alkupaiva = kausi.alkupaiva,
                        paattymispaiva = kausi.paattymispaiva,
                        jatkorekisterointi = ensimmainen != null && kausi.alkupaiva > ensimmainen,
                        arviointioikeudet =
                            kausi.oikeudet.sortedBy { it.kieli }.map { oikeus ->
                                Arviointioikeus(
                                    id = oikeus.id?.toInt(),
                                    kieli = oikeus.kieli,
                                    tasot = oikeus.tasot.sorted(),
                                )
                            },
                    )
                }
        }
    }
}
