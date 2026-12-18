package fi.oph.kitu.yki

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.tiedontuontischema.TiedonsiirtoFailure
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.media.Content
import io.swagger.v3.oas.annotations.media.Schema
import io.swagger.v3.oas.annotations.responses.ApiResponse
import io.swagger.v3.oas.annotations.responses.ApiResponses
import io.swagger.v3.oas.annotations.tags.Tag
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

data class VirheellisenOppijanumeronPoistoPyynto(
    @field:Schema(description = "Suorituksen tunniste Solkissa", example = "123456")
    val solkiId: Int,
    @field:Schema(
        description = "Suoritukselle virheellisesti merkitty oppijanumero",
        example = "1.2.246.562.24.00000000001",
    )
    val oppijanumero: String,
    @field:Schema(description = "Tosi = tarkista vain, mitä tehtäisiin; oletuksena tosi")
    val kuivaharjoitus: Boolean = true,
)

@RestController
@RequestMapping("/yki/api")
class YkiVirheellinenOppijanumeroApiController(
    private val service: YkiVirheellinenOppijanumeroService,
) {
    @PostMapping("/virheellinen-oppijanumero")
    @Tag(name = "oauth2")
    @Operation(
        summary = "YKI-suorituksen virheellisen oppijanumeron poisto",
        description =
            "Mitätöi KOSKI-järjestelmästä opiskeluoikeuden, jonka suoritus on lähettänyt annetulle " +
                "oppijanumerolle, ja poistaa oppijanumeron suorituksen jokaiselta versiolta, jolla se on. " +
                "Ilman oppijanumeroa suoritusta ei lähetetä KOSKI-järjestelmään eikä " +
                "ilmoittautumisjärjestelmään. Sallittu vain nimetyille kutsujille.",
    )
    @ApiResponses(
        value = [
            ApiResponse(
                responseCode = "200",
                description = "Poistettu, tai kuivaharjoituksessa poistettavissa",
                content = [Content(schema = Schema(implementation = VirheellisenOppijanumeronPoisto::class))],
            ),
            ApiResponse(responseCode = "400", description = "Virheellinen oppijanumero"),
            ApiResponse(responseCode = "403", description = "Kutsuja ei ole sallittujen listalla"),
            ApiResponse(responseCode = "404", description = "Suoritukselta ei löydy tätä oppijanumeroa"),
            ApiResponse(responseCode = "422", description = "Suoritusta ei voi muuntaa KOSKI-pyynnöksi"),
            ApiResponse(responseCode = "502", description = "KOSKI-järjestelmä hylkäsi mitätöinnin"),
        ],
    )
    fun poista(
        @RequestBody pyynto: VirheellisenOppijanumeronPoistoPyynto,
    ): ResponseEntity<*> {
        val oppijanumero =
            Oid.parse(pyynto.oppijanumero).getOrNull()
                ?: return TiedonsiirtoFailure.badRequest("Virheellinen oppijanumero").toResponseEntity()

        return service.poista(pyynto.solkiId, oppijanumero, pyynto.kuivaharjoitus).fold(
            ifLeft = { virhe ->
                val status =
                    when (virhe) {
                        is VirheellisenOppijanumeronPoistoVirhe.EiLoydy -> HttpStatus.NOT_FOUND
                        is VirheellisenOppijanumeronPoistoVirhe.MuunnosEpaonnistui -> HttpStatus.UNPROCESSABLE_ENTITY
                        is VirheellisenOppijanumeronPoistoVirhe.KoskiHylkasi -> HttpStatus.BAD_GATEWAY
                    }
                TiedonsiirtoFailure(status, listOf(virhe.message)).toResponseEntity()
            },
            ifRight = { ResponseEntity.ok(it) },
        )
    }
}
