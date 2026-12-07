package fi.oph.kitu.yki.arvioijat.hakemus

import fi.oph.kitu.ataru.OptionAnswer
import fi.oph.kitu.ataru.StatesAndFilters

/**
 * Ehdot, joilla hakemus haetaan kituun virkailijan tarkistettavaksi.
 *
 * [atarunTilat] ja [atarunSuodatus] ajetaan jo atarussa, joten ehdot tayttamattomia hakemuksia ei
 * siirry kituun lainkaan: vain passivoimattomat hakemukset, jotka virkailija on atarussa merkinnyt
 * kasitellyiksi ja joiden kielitaitovaatimuksen han on merkinnyt tayttyvaksi. Muuttuvat ehdot kuuluvat atarun puolelle, koska vahvistettua hakemusta ei
 * haeta uudelleen ja atarun listaukselta poistunut tarkistettava hakemus poistuu kitusta seuraavalla haulla.
 * Siirto jattaa lisaksi itse pois passivoidut ja henkilottomat hakemukset.
 *
 * Paatosmaksu: ASTU-maksullisella lomakkeella atarun maksupolleri siirtaa hakemuksen tilasta
 * `decision-fee-outstanding` tilaan `processed` vasta maksun jalkeen, joten `processed` odottaa maksua.
 * Virkailija voi kuitenkin asettaa `processed`-tilan myos kasin, joten kitu nayttaa maksun tilan
 * tarkistuksessa ([Maksutieto]) eika pida tilaa todisteena maksusta.
 *
 * [koulutettavienTilat]: sama kielitaitovaatimus, mutta hakemus on viela atarussa kasittelyssa. Naiden
 * hakijat lahetetaan Solkiin koulutettavina ([KoulutettavienLahetysService]) eika heita tuoda tarkistettaviksi.
 */
object ArvioijahakemusKriteeri {
    val atarunSuodatus: List<OptionAnswer> = emptyList()

    private val kielitaitovaatimusTayttyy: Map<String, Map<String, Boolean>> =
        StatesAndFilters.PERUSSUODATTIMET +
            mapOf(
                "active-status" to mapOf("active" to true, "passive" to false),
                "language-requirement" to
                    mapOf(
                        "unreviewed" to false,
                        "fulfilled" to true,
                        "unfulfilled" to false,
                    ),
            )

    val atarunTilat: StatesAndFilters =
        StatesAndFilters(filters = kielitaitovaatimusTayttyy, processingStatesToInclude = listOf("processed"))

    val koulutettavienTilat: StatesAndFilters =
        StatesAndFilters(filters = kielitaitovaatimusTayttyy, processingStatesToInclude = listOf("processing"))
}
