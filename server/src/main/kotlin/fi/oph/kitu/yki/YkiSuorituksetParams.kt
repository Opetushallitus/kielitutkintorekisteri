package fi.oph.kitu.yki
import fi.oph.kitu.csv.buildCsvFilename
import fi.oph.kitu.csv.toCsvFilenameSegment
import fi.oph.kitu.html.table.ColumnTag
import fi.oph.kitu.html.table.PaginatedListViewParams
import fi.oph.kitu.html.table.RenderableDisplayTableEnum
import fi.oph.kitu.html.table.valintaDescription
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.i18n.aikarajausDescription
import fi.oph.kitu.jdbc.SortDirection
import fi.oph.kitu.util.SearchTerms
import fi.oph.kitu.webmvc.toTrueOrNull
import fi.oph.kitu.webmvc.toUrlParam
import fi.oph.kitu.yki.suoritukset.YkiSuoritusAikaryhmittely
import fi.oph.kitu.yki.suoritukset.YkiSuoritusColumn
import fi.oph.kitu.yki.suoritukset.YkiSuoritusEntity
import fi.oph.kitu.yki.suoritukset.YkiSuoritusFilter
import fi.oph.kitu.yki.suoritukset.YkiSuoritusOrder
import fi.oph.kitu.yki.suoritukset.YkiSuoritusTilastoColumn
import org.springframework.format.annotation.DateTimeFormat
import java.time.LocalDate

private val LISTAN_SARAKKEET =
    RenderableDisplayTableEnum.getByTags<YkiSuoritusColumn, YkiSuoritusEntity>(setOf(ColumnTag.LIST_VIEW)).toSet()

data class YkiSuorituksetParams(
    var versionHistory: Boolean = false,
    override var limit: Int = 100,
    override var page: Int = 1,
    var sortColumn: YkiSuoritusColumn = YkiSuoritusColumn.Tutkintopaiva,
    var sortDirection: SortDirection = SortDirection.DESC,
    var search: String = "",
    var recallSearch: Boolean = false,
    @param:DateTimeFormat(iso = DateTimeFormat.ISO.DATE)
    var tutkintoalku: LocalDate? = null,
    @param:DateTimeFormat(iso = DateTimeFormat.ISO.DATE)
    var tutkintoloppu: LocalDate? = null,
    var tutkintokieli: List<Tutkintokieli> = emptyList(),
    var tutkintotaso: List<Tutkintotaso> = emptyList(),
    override var piilotaHenkilotiedot: Boolean = false,
    val piilotaVanhentuneetTiedot: Boolean = false,
    val taydennaHetut: Boolean = false,
    val arviointitila: List<Arviointitila> = emptyList(),
    val suoritustulos: List<Suoritustulos> = emptyList(),
    @param:DateTimeFormat(iso = DateTimeFormat.ISO.DATE)
    var tuontialku: LocalDate? = null,
    @param:DateTimeFormat(iso = DateTimeFormat.ISO.DATE)
    var tuontiloppu: LocalDate? = null,
    var tilastoSortColumn: YkiSuoritusTilastoColumn = YkiSuoritusTilastoColumn.Tutkintopaiva,
    var tilastoSortDirection: SortDirection = SortDirection.DESC,
    var aikaryhmittely: YkiSuoritusAikaryhmittely? = null,
    var ryhmittely: List<YkiSuoritusTilastoColumn>? = null,
) : PaginatedListViewParams {
    override fun toMap(): Map<String, String?> =
        mapOf(
            "recallSearch" to search.isNotEmpty().toTrueOrNull(),
            "versionHistory" to versionHistory.toTrueOrNull(),
            "page" to page.toString(),
            "sortColumn" to sortColumn.urlParam,
            "sortDirection" to sortDirection.name,
            "tutkintoalku" to tutkintoalku?.toString(),
            "tutkintoloppu" to tutkintoloppu?.toString(),
            "tutkintokieli" to tutkintokieli.toUrlParam(),
            "tutkintotaso" to tutkintotaso.toUrlParam(),
            "piilotaHenkilotiedot" to piilotaHenkilotiedot.toTrueOrNull(),
            "piilotaVanhentuneetTiedot" to piilotaVanhentuneetTiedot.toTrueOrNull(),
            "taydennaHetut" to taydennaHetut.toTrueOrNull(),
            "arviointitila" to arviointitila.toUrlParam(),
            "suoritustulos" to suoritustulos.toUrlParam(),
            "tuontialku" to tuontialku?.toString(),
            "tuontiloppu" to tuontiloppu?.toString(),
            "tilastoSortColumn" to
                tilastoSortColumn.takeIf { it != YkiSuoritusTilastoColumn.Tutkintopaiva }?.urlParam,
            "tilastoSortDirection" to tilastoSortDirection.takeIf { it != SortDirection.DESC }?.name,
            "aikaryhmittely" to valittuAikaryhmittely().name.takeUnless { onOletusryhmittely() },
            "ryhmittely" to
                valitutMuutRyhmittelyt()
                    .takeUnless { onOletusryhmittely() || it.isEmpty() }
                    ?.joinToString(",") { it.urlParam },
        )

    fun valittuAikaryhmittely(): YkiSuoritusAikaryhmittely = aikaryhmittely ?: YkiSuoritusAikaryhmittely.Tutkintopaiva

    fun valitutMuutRyhmittelyt(): List<YkiSuoritusTilastoColumn> =
        if (aikaryhmittely == null && ryhmittely == null) {
            YkiSuoritusTilastoColumn.oletusMuutRyhmittelyt
        } else {
            YkiSuoritusTilastoColumn.muutRyhmittelyt.filter { it in ryhmittely.orEmpty() }
        }

    fun valittuRyhmittely(): List<YkiSuoritusTilastoColumn> =
        listOfNotNull(valittuAikaryhmittely().sarake) + valitutMuutRyhmittelyt()

    private fun onOletusryhmittely() = valittuRyhmittely() == YkiSuoritusTilastoColumn.oletusryhmittely

    fun tilastoJarjestys(): Pair<YkiSuoritusTilastoColumn, SortDirection> {
        val ryhmat = valittuRyhmittely()
        val ensimmainen = ryhmat.firstOrNull()
        return when {
            tilastoSortColumn == YkiSuoritusTilastoColumn.Lukumaara || tilastoSortColumn in ryhmat -> {
                tilastoSortColumn to tilastoSortDirection
            }

            ensimmainen == null -> {
                YkiSuoritusTilastoColumn.Lukumaara to tilastoSortDirection
            }

            ensimmainen in YkiSuoritusTilastoColumn.aikasarakkeet -> {
                ensimmainen to SortDirection.DESC
            }

            else -> {
                ensimmainen to SortDirection.ASC
            }
        }
    }

    fun toFilter() =
        YkiSuoritusFilter(
            search = SearchTerms.from(search),
            alkupaiva = tutkintoalku,
            loppupaiva = tutkintoloppu,
            tutkintokieli = tutkintokieli,
            tutkintotaso = tutkintotaso,
            arviointitila = arviointitila,
            suoritustulos = suoritustulos,
            tuontialku = tuontialku,
            tuontiloppu = tuontiloppu,
        )

    fun toOrder() =
        YkiSuoritusOrder(
            sortColumn = sortColumn,
            sortDirection = sortDirection,
        )

    fun toListOrder() =
        if (sortColumn in LISTAN_SARAKKEET) toOrder() else YkiSuoritusOrder(sortDirection = sortDirection)

    override fun excludeTags(): Set<ColumnTag> =
        super.excludeTags() +
            setOfNotNull(
                if (piilotaVanhentuneetTiedot) ColumnTag.OBSOLETE else null,
                if (versionHistory) null else ColumnTag.VERSION_HISTORY_ONLY,
            )

    fun hetutTaydennetaan() = taydennaHetut && !piilotaHenkilotiedot

    fun csvFileName() =
        buildCsvFilename(
            "yki_suoritukset",
            piilotaHenkilotiedot,
            tutkintokieli.toCsvFilenameSegment(),
            tutkintotaso.toCsvFilenameSegment(),
            arviointitila.toCsvFilenameSegment(),
            suoritustulos.toCsvFilenameSegment(),
            tutkintoalku?.toString(),
            tutkintoloppu?.toString(),
            tuontialku?.let { "tuonti_$it" },
            tuontiloppu?.let { "tuonti_$it" },
        )

    fun tilastoCsvFileName() =
        buildCsvFilename(
            "yki_suoritustilastot",
            true,
            valittuRyhmittely()
                .takeUnless { onOletusryhmittely() }
                ?.let { ryhmat -> "ryhmittely_" + ryhmat.joinToString("-") { it.urlParam }.ifEmpty { "ei" } },
            tutkintokieli.toCsvFilenameSegment(),
            tutkintotaso.toCsvFilenameSegment(),
            arviointitila.toCsvFilenameSegment(),
            suoritustulos.toCsvFilenameSegment(),
            tutkintoalku?.toString(),
            tutkintoloppu?.toString(),
            tuontialku?.let { "tuonti_$it" },
            tuontiloppu?.let { "tuonti_$it" },
        )

    fun ilmanRajauksia() =
        YkiSuorituksetParams(
            limit = limit,
            sortColumn = sortColumn,
            sortDirection = sortDirection,
            tilastoSortColumn = tilastoSortColumn,
            tilastoSortDirection = tilastoSortDirection,
            aikaryhmittely = aikaryhmittely,
            ryhmittely = ryhmittely,
        )

    fun onRajattu() = copy(page = 1, recallSearch = false, search = search.trim()) != ilmanRajauksia()

    fun filterDescriptions(): List<String> =
        listOfNotNull(
            aikarajausDescription(tutkintoalku, tutkintoloppu),
            aikarajausDescription(tuontialku, tuontiloppu, prefix = UiText.Filter.rekisteriintuontiaikaPrefix),
            valintaDescription(UiText.Yki.Sarake.tutkintokieli, tutkintokieli),
            valintaDescription(UiText.Yki.Sarake.tutkintotaso, tutkintotaso),
            valintaDescription(UiText.Yki.Sarake.arviointitila, arviointitila),
            valintaDescription(UiText.Yki.Sarake.suoritustulos, suoritustulos),
            if (piilotaHenkilotiedot) UiText.Filter.henkilotiedotPiilotettu.toString() else null,
            if (piilotaVanhentuneetTiedot) UiText.Yki.vanhentuneetPiilotettu.toString() else null,
            if (versionHistory) UiText.Yki.naytaVersiohistoria.toString() else null,
            if (hetutTaydennetaan()) UiText.Yki.hetutTaydennetaan.toString() else null,
        )
}
