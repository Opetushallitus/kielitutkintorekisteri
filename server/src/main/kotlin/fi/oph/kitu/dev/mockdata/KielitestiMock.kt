package fi.oph.kitu.dev.mockdata

import fi.oph.kitu.kotoutumiskoulutus.suoritukset.Arvosana
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritus
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.Testikieli
import java.time.LocalDate
import kotlin.random.Random

val kotoCourses =
    listOf(
        // Some values are duplicated in order to give them more weight for random selection
        "suomen kielen alkeet",
        "suomen kielen alkeet",
        "suomen kielen alkeet",
        "suomen kielen jatkokurssi",
        "suomen kielen jatkokurssi",
        "suomen kielen jatkokurssi",
        "ruotsin kielen alkeet",
        "ruotsin kielen jatkokurssi",
        "suomen kieli työelämään",
    )

val tehtavapaketit =
    listOf(
        "fi_suomi",
        "sv_svenska",
        null,
    )

fun generateRandomKielitestiSuoritus(random: Random = Random): KielitestiSuoritus {
    val oppilas = generateRandomPerson()
    val teacher = generateRandomPerson()

    return KielitestiSuoritus(
        id = null,
        etunimet = oppilas.etunimet,
        sukunimi = oppilas.sukunimi,
        kutsumanimi = oppilas.kutsumanimi,
        oppijanumero = generateRandomUserOid(random),
        email = oppilas.email,
        suoritusaika = getRandomInstant(LocalDate.of(2000, 1, 1).toInstant(), random = random),
        oppilaitosOid = generateRandomOrganizationOid(),
        kurssiId = (0..999999999).random(random),
        kurssi = kotoCourses.random(),
        luetunYmmartaminen = Arvosana.fromString(cefrLanguageLevels.random()),
        kuullunYmmartaminen = Arvosana.fromString(cefrLanguageLevels.random()),
        puhe = Arvosana.fromString(cefrLanguageLevels.random()),
        kirjoittaminen = Arvosana.fromString(cefrLanguageLevels.random()),
        testikieli = Testikieli.FIN,
        opettajanEmail = teacher.email,
        tehtavapaketti = tehtavapaketit.random(),
    )
}

const val UUSINTOJEN_OSUUS = 0.1
const val UUSINTOJA_ENINTAAN = 3

fun generateRandomKielitestiSuorituksetUusinnoilla(
    count: Int,
    random: Random = Random,
): List<KielitestiSuoritus> =
    List(count) { generateRandomKielitestiSuoritus(random) }.flatMap { ensisuoritus ->
        if (random.nextDouble() < UUSINTOJEN_OSUUS) {
            generateSequence(ensisuoritus) { generateRandomUusintasuoritus(it, random) }
                .take(1 + random.nextInt(1, UUSINTOJA_ENINTAAN + 1))
                .toList()
        } else {
            listOf(ensisuoritus)
        }
    }

fun generateRandomUusintasuoritus(
    edellinen: KielitestiSuoritus,
    random: Random = Random,
): KielitestiSuoritus =
    generateRandomKielitestiSuoritus(random).copy(
        etunimet = edellinen.etunimet,
        sukunimi = edellinen.sukunimi,
        kutsumanimi = edellinen.kutsumanimi,
        oppijanumero = edellinen.oppijanumero,
        email = edellinen.email,
        suoritusaika = getRandomInstant(edellinen.suoritusaika!!, random = random),
    )
