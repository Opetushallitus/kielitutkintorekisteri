package fi.oph.kitu.kotoutumiskoulutus.suoritukset

data class Suorituskerta(
    val jarjestysnumero: Int,
) {
    init {
        require(jarjestysnumero >= 1) { "Suorituskerran järjestysnumero alkaa ykkösestä" }
    }

    val onUusinta: Boolean get() = jarjestysnumero > 1

    val uusinnanNumero: Int? get() = (jarjestysnumero - 1).takeIf { onUusinta }
}
