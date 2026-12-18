package fi.oph.kitu.i18n

object UiText {
    val appTitle: LocalizedString get() = tr("appTitle")

    object Nav {
        val yki: LocalizedString get() = tr("nav.yki")
        val kotoutumiskoulutuksenPaattotesti: LocalizedString
            get() = tr("nav.kotoutumiskoulutuksenPaattotesti")
        val vkt: LocalizedString get() = tr("nav.vkt")
        val yllapito: LocalizedString get() = tr("nav.yllapito")

        val suoritukset: LocalizedString get() = tr("nav.suoritukset")
        val arvioijat: LocalizedString get() = tr("nav.arvioijat")
        val tarkistusarvioinnit: LocalizedString get() = tr("nav.tarkistusarvioinnit")
        val tehtavapaketit: LocalizedString get() = tr("nav.tehtavapaketit")
        val kaikkiSuoritukset: LocalizedString get() = tr("nav.kaikkiSuoritukset")
        val erinomaisenTaidonIlmoittautuneet: LocalizedString
            get() = tr("nav.erinomaisenTaidonIlmoittautuneet")
        val erinomaisenTaidonSuoritukset: LocalizedString
            get() = tr("nav.erinomaisenTaidonSuoritukset")
        val hyvanJaTyydyttavanSuoritukset: LocalizedString
            get() = tr("nav.hyvanJaTyydyttavanSuoritukset")
        val vktUusintaoikeudet: LocalizedString get() = tr("nav.vktUusintaoikeudet")
        val erajojenHallinta: LocalizedString get() = tr("nav.erajojenHallinta")
    }

    object Etusivu {
        val ykiSuoritukset: LocalizedString get() = tr("etusivu.ykiSuoritukset")
        val ykiArvioijat: LocalizedString get() = tr("etusivu.ykiArvioijat")
        val arvioijienSolkiVirheet: LocalizedString
            get() = tr("etusivu.arvioijienSolkiVirheet")
        val virheellisetArvioijahakemukset: LocalizedString
            get() = tr("etusivu.virheellisetArvioijahakemukset")
        val tarkistettavatArvioijahakemukset: LocalizedString
            get() = tr("etusivu.tarkistettavatArvioijahakemukset")
        val koskiSiirronVirheet: LocalizedString
            get() = tr("etusivu.koskiSiirronVirheet")
        val tuonninVirheet: LocalizedString get() = tr("etusivu.tuonninVirheet")
        val kaynnissaOlevatErajot: LocalizedString
            get() = tr("etusivu.kaynnissaOlevatErajot")
        val erajotVirhetilassa: LocalizedString
            get() = tr("etusivu.erajotVirhetilassa")
        val viimeisinSaapunutSuoritus: LocalizedString
            get() = tr("etusivu.viimeisinSaapunutSuoritus")
        val tyhjennaKaannosvalimuisti: LocalizedString
            get() = tr("etusivu.tyhjennaKaannosvalimuisti")
    }

    object Error {
        val internalServerError: LocalizedString get() = tr("error.internalServerError")
        val sivuaEiLoydy: LocalizedString get() = tr("error.sivuaEiLoydy")
        val virheellinenPyynto: LocalizedString get() = tr("error.virheellinenPyynto")
        val virheellinenPyyntoOhje: LocalizedString
            get() =
                tr("error.virheellinenPyyntoOhje")
        val eiKayttooikeuksia: LocalizedString get() =
            tr("error.eiKayttooikeuksia")
        val katsoVirheet: LocalizedString get() = tr("error.katsoVirheet")
        val jaljitystunniste: LocalizedString get() = tr("error.jaljitystunniste")
        val oppijaEiLoydyOnr: LocalizedString
            get() = tr("error.oppijaEiLoydyOnr")
        val oppijanHakuOnrEpaonnistui: LocalizedString
            get() =
                tr("error.oppijanHakuOnrEpaonnistui")

        fun jarjestelmassaVirheita(count: Long) = tr("error.jarjestelmassaVirheita").interpolate("count" to count)

        fun koskiSiirtoEpaonnistunut(count: Long) =
            tr("error.koskiSiirtoEpaonnistunut")
                .interpolate("count" to count)
    }

    object Vkt {
        val yhteensa: LocalizedString get() = tr("vkt.yhteensa")
        val integraatiot: LocalizedString get() = tr("vkt.integraatiot")
        val tiedoissaPuutteita: LocalizedString
            get() =
                tr("vkt.tiedoissaPuutteita")
        val siirtoAjastettu: LocalizedString
            get() = tr("vkt.siirtoAjastettu")
        val tiedotSiirretty: LocalizedString
            get() = tr("vkt.tiedotSiirretty")
        val tiedonsiirtotilaVirheellinen: LocalizedString
            get() = tr("vkt.tiedonsiirtotilaVirheellinen")
        val opiskeluoikeudenOid: LocalizedString get() = tr("vkt.opiskeluoikeudenOid")
        val tutkinnot: LocalizedString get() = tr("vkt.tutkinnot")
        val osakokeet: LocalizedString get() = tr("vkt.osakokeet")
        val koskiTiedonsiirtovirheet: LocalizedString
            get() = tr("vkt.koskiTiedonsiirtovirheet")
        val naytaJson: LocalizedString get() = tr("vkt.naytaJson")
        val yksiloity: LocalizedString get() = tr("vkt.yksiloity")
        val yksilointiaYritetty: LocalizedString get() = tr("vkt.yksilointiaYritetty")
        val eiYksiloity: LocalizedString get() = tr("vkt.eiYksiloity")
        val suodata: LocalizedString get() = tr("vkt.suodata")

        val arvioinninTila: LocalizedString get() = tr("vkt.arvioinninTila")
        val vainPoistettavat: LocalizedString get() = tr("vkt.vainPoistettavat")
        val vainEiPoistettavat: LocalizedString
            get() =
                tr("vkt.vainEiPoistettavat")
        val arvioituOsittain: LocalizedString
            get() = tr("vkt.arvioituOsittain")
        val arviointejaPuuttuu: LocalizedString get() = tr("vkt.arviointejaPuuttuu")

        val alkaen: LocalizedString get() = tr("vkt.alkaen")
        val paattyen: LocalizedString get() = tr("vkt.paattyen")
        val erinomaisenArvioinninTila: LocalizedString
            get() = tr("vkt.erinomaisenArvioinninTila")
        val poistettavaksiMerkitty: LocalizedString
            get() = tr("vkt.poistettavaksiMerkitty")
        val naytaKaikki: LocalizedString get() = tr("vkt.naytaKaikki")
        val naytaVainPoistettavat: LocalizedString
            get() = tr("vkt.naytaVainPoistettavat")
        val piilotaPoistettavat: LocalizedString
            get() = tr("vkt.piilotaPoistettavat")
        val oppijanumeroTaiNimi: LocalizedString get() = tr("vkt.oppijanumeroTaiNimi")
        val tutkinnonTaso: LocalizedString get() = tr("vkt.tutkinnonTaso")
        val kieli: LocalizedString get() = tr("vkt.kieli")
        val koski: LocalizedString get() = tr("vkt.koski")
        val tutkinto: LocalizedString get() = tr("vkt.tutkinto")
        val arvosana: LocalizedString get() = tr("vkt.arvosana")
        val arviointipaiva: LocalizedString get() = tr("vkt.arviointipaiva")
        val arviointiPuuttuu: LocalizedString get() = tr("vkt.arviointiPuuttuu")
        val arvioinnitPuuttuvat: LocalizedString get() = tr("vkt.arvioinnitPuuttuvat")
        val osakoePuuttuu: LocalizedString get() = tr("vkt.osakoePuuttuu")
        val henkilotunnus: LocalizedString get() = tr("vkt.henkilotunnus")
        val henkiloOid: LocalizedString get() = tr("vkt.henkiloOid")
        val syntymaaika: LocalizedString get() = tr("vkt.syntymaaika")
        val yksilointi: LocalizedString get() = tr("vkt.yksilointi")
        val erinomainen: LocalizedString get() = tr("vkt.erinomainen")
        val hylatty: LocalizedString get() = tr("vkt.hylatty")
        val eiSuoritusta: LocalizedString get() = tr("vkt.eiSuoritusta")
        val osakoe: LocalizedString get() = tr("vkt.osakoe")
        val muutoksetTallennettu: LocalizedString
            get() = tr("vkt.muutoksetTallennettu")
        val merkittyKasitellyksiEiOid: LocalizedString
            get() =
                tr("vkt.merkittyKasitellyksiEiOid")
        val diaarinumero: LocalizedString get() = tr("vkt.diaarinumero")
        val varhaisinTutkintopaiva: LocalizedString get() = tr("vkt.varhaisinTutkintopaiva")

        object Sarake {
            val ilmoittautumisenTunniste: LocalizedString
                get() = tr("vkt.sarake.ilmoittautumisenTunniste")
            val sukunimi: LocalizedString get() = tr("vkt.sarake.sukunimi")
            val etunimet: LocalizedString get() = tr("vkt.sarake.etunimet")
            val oppijanumero: LocalizedString get() = tr("vkt.sarake.oppijanumero")
            val taitotaso: LocalizedString get() = tr("vkt.sarake.taitotaso")
            val tutkintokieli: LocalizedString get() = tr("vkt.sarake.tutkintokieli")
            val tutkintopaiva: LocalizedString get() = tr("vkt.sarake.tutkintopaiva")
            val suorituspaikkakunta: LocalizedString
                get() = tr("vkt.sarake.suorituspaikkakunta")
            val vastaanottajanOid: LocalizedString
                get() = tr("vkt.sarake.vastaanottajanOid")
            val vastaanottaja: LocalizedString
                get() = tr("vkt.sarake.vastaanottaja")
            val puhuminen: LocalizedString get() = tr("vkt.sarake.puhuminen")
            val puheenYmmartaminen: LocalizedString
                get() = tr("vkt.sarake.puheenYmmartaminen")
            val kirjoittaminen: LocalizedString get() = tr("vkt.sarake.kirjoittaminen")
            val tekstinYmmartaminen: LocalizedString
                get() = tr("vkt.sarake.tekstinYmmartaminen")
            val uusittavaOsakoe: LocalizedString get() = tr("vkt.sarake.uusittavaOsakoe")
            val hylkaamispaatos: LocalizedString get() = tr("vkt.sarake.hylkaamispaatos")
            val oikeusPaattyy: LocalizedString get() = tr("vkt.sarake.oikeusPaattyy")
            val puhelinnumero: LocalizedString get() = tr("vkt.sarake.puhelinnumero")
            val sahkoposti: LocalizedString get() = tr("vkt.sarake.sahkoposti")
            val katuosoite: LocalizedString get() = tr("vkt.sarake.katuosoite")
            val postinumero: LocalizedString get() = tr("vkt.sarake.postinumero")
            val postitoimipaikka: LocalizedString get() = tr("vkt.sarake.postitoimipaikka")
            val maa: LocalizedString get() = tr("vkt.sarake.maa")

            val tutkintoryhma: LocalizedString
                get() = tr("vkt.sarake.tutkintoryhma")
            val virhe: LocalizedString get() = tr("vkt.sarake.virhe")
            val aikaleima: LocalizedString get() = tr("vkt.sarake.aikaleima")
            val pyynto: LocalizedString get() = tr("vkt.sarake.pyynto")
            val piilotus: LocalizedString get() = tr("vkt.sarake.piilotus")
        }

        object Uusintaoikeus {
            val kuvaus: LocalizedString get() = tr("vkt.uusintaoikeus.kuvaus")
            val tarkastelupaiva: LocalizedString get() = tr("vkt.uusintaoikeus.tarkastelupaiva")
            val henkiloita: LocalizedString get() = tr("vkt.uusintaoikeus.henkiloita")
            val uusittaviaOsakokeita: LocalizedString
                get() = tr("vkt.uusintaoikeus.uusittaviaOsakokeita")
            val eiOikeutettuja: LocalizedString get() = tr("vkt.uusintaoikeus.eiOikeutettuja")
        }
    }

    object Yki {
        object Integraatio {
            val solki: LocalizedString get() = tr("yki.integraatio.solki")
            val kielitutkintorekisteri: LocalizedString get() = tr("yki.integraatio.kielitutkintorekisteri")
            val kaavionKuvaus: LocalizedString get() = tr("yki.integraatio.kaavionKuvaus")
            val vastaanotettu: LocalizedString get() = tr("yki.integraatio.vastaanotettu")
            val siirretty: LocalizedString get() = tr("yki.integraatio.siirretty")
            val siirtoEpaonnistui: LocalizedString get() = tr("yki.integraatio.siirtoEpaonnistui")
            val odottaaSiirtoa: LocalizedString get() = tr("yki.integraatio.odottaaSiirtoa")
            val eiLaheteta: LocalizedString get() = tr("yki.integraatio.eiLaheteta")
            val lahetysEpaonnistui: LocalizedString get() = tr("yki.integraatio.lahetysEpaonnistui")
            val odottaaLahetysta: LocalizedString get() = tr("yki.integraatio.odottaaLahetysta")
            val viimeisinYritys: LocalizedString get() = tr("yki.integraatio.viimeisinYritys")
            val edellinenLahetys: LocalizedString get() = tr("yki.integraatio.edellinenLahetys")
            val yritetaanUudelleen: LocalizedString get() = tr("yki.integraatio.yritetaanUudelleen")
            val aikaEiTiedossa: LocalizedString get() = tr("yki.integraatio.aikaEiTiedossa")
            val eiOpiskeluoikeutta: LocalizedString get() = tr("yki.integraatio.eiOpiskeluoikeutta")
            val vilppiaEiLaheteta: LocalizedString get() = tr("yki.integraatio.vilppiaEiLaheteta")
            val eiOppijanumeroa: LocalizedString get() = tr("yki.integraatio.eiOppijanumeroa")
            val opiskeluoikeusMitatoity: LocalizedString get() = tr("yki.integraatio.opiskeluoikeusMitatoity")
        }

        object OppijanumeronVaihto {
            val painike: LocalizedString get() = tr("yki.oppijanumeronVaihto.painike")
            val otsikko: LocalizedString get() = tr("yki.oppijanumeronVaihto.otsikko")
            val ohje: LocalizedString get() = tr("yki.oppijanumeronVaihto.ohje")
            val uusiOppijanumero: LocalizedString get() = tr("yki.oppijanumeronVaihto.uusiOppijanumero")
            val haeTiedot: LocalizedString get() = tr("yki.oppijanumeronVaihto.haeTiedot")
            val vahvistusOtsikko: LocalizedString get() = tr("yki.oppijanumeronVaihto.vahvistusOtsikko")
            val nykyisetTiedot: LocalizedString get() = tr("yki.oppijanumeronVaihto.nykyisetTiedot")
            val uudetTiedot: LocalizedString get() = tr("yki.oppijanumeronVaihto.uudetTiedot")
            val nimetKorvataan: LocalizedString get() = tr("yki.oppijanumeronVaihto.nimetKorvataan")
            val koskiMitatointi: LocalizedString get() = tr("yki.oppijanumeronVaihto.koskiMitatointi")
            val koskiUusiSiirto: LocalizedString get() = tr("yki.oppijanumeronVaihto.koskiUusiSiirto")
            val masterEri: LocalizedString get() = tr("yki.oppijanumeronVaihto.masterEri")
            val passivoitu: LocalizedString get() = tr("yki.oppijanumeronVaihto.passivoitu")
            val duplikaatti: LocalizedString get() = tr("yki.oppijanumeronVaihto.duplikaatti")
            val vahvista: LocalizedString get() = tr("yki.oppijanumeronVaihto.vahvista")
            val peruuta: LocalizedString get() = tr("yki.oppijanumeronVaihto.peruuta")
            val virheellinenOppijanumero: LocalizedString get() = tr("yki.oppijanumeronVaihto.virheellinenOppijanumero")
            val samaOppijanumero: LocalizedString get() = tr("yki.oppijanumeronVaihto.samaOppijanumero")
            val eiYksiloity: LocalizedString get() = tr("yki.oppijanumeronVaihto.eiYksiloity")
            val onrEiLoydy: LocalizedString get() = tr("yki.oppijanumeronVaihto.onrEiLoydy")
            val onrVirhe: LocalizedString get() = tr("yki.oppijanumeronVaihto.onrVirhe")
            val koodistoVirhe: LocalizedString get() = tr("yki.oppijanumeronVaihto.koodistoVirhe")
            val eiViimeisinVersio: LocalizedString get() = tr("yki.oppijanumeronVaihto.eiViimeisinVersio")
            val muuttunut: LocalizedString get() = tr("yki.oppijanumeronVaihto.muuttunut")
            val muunnosEpaonnistui: LocalizedString get() = tr("yki.oppijanumeronVaihto.muunnosEpaonnistui")
            val koskiHylkasi: LocalizedString get() = tr("yki.oppijanumeronVaihto.koskiHylkasi")
        }

        val suodata: LocalizedString get() = tr("yki.suodata")
        val arvioijiaYhteensa: LocalizedString get() = tr("yki.arvioijiaYhteensa")
        val hakusanaArvioija: LocalizedString
            get() = tr("yki.hakusanaArvioija")
        val hakusanaTarkistusarviointi: LocalizedString
            get() = tr("yki.hakusanaTarkistusarviointi")
        val tarkistusarviointejaYhteensa: LocalizedString
            get() = tr("yki.tarkistusarviointejaYhteensa")
        val lisaaArvioija: LocalizedString get() = tr("yki.lisaaArvioija")
        val odottaaLahetysta: LocalizedString get() = tr("yki.odottaaLahetysta")
        val solkiLahetysOnnistui: LocalizedString get() = tr("yki.solkiLahetysOnnistui")
        val solkiLahetysEpaonnistui: LocalizedString
            get() = tr("yki.solkiLahetysEpaonnistui")
        val solkiLahetystenVirheet: LocalizedString
            get() = tr("yki.solkiLahetystenVirheet")
        val naytaAnonymisoidutArvioijat: LocalizedString
            get() = tr("yki.naytaAnonymisoidutArvioijat")
        val suorituksiaYhteensa: LocalizedString get() = tr("yki.suorituksiaYhteensa")
        val tarkistusarvioinnit: LocalizedString
            get() = tr("yki.tarkistusarvioinnit")
        val naytaHyvaksytyt: LocalizedString
            get() = tr("yki.naytaHyvaksytyt")
        val takaisinOdottaviin: LocalizedString
            get() = tr("yki.takaisinOdottaviin")
        val tutkintotoimikunnanKokous: LocalizedString
            get() = tr("yki.tutkintotoimikunnanKokous")
        val naytaUusinVersio: LocalizedString get() = tr("yki.naytaUusinVersio")
        val henkilotiedot: LocalizedString get() = tr("yki.henkilotiedot")
        val teeYksilointi: LocalizedString
            get() = tr("yki.teeYksilointi")
        val todistuksenPostitusosoite: LocalizedString
            get() = tr("yki.todistuksenPostitusosoite")
        val tutkinnonTiedot: LocalizedString get() = tr("yki.tutkinnonTiedot")
        val arviointi: LocalizedString get() = tr("yki.arviointi")
        val integraatiot: LocalizedString get() = tr("yki.integraatiot")
        val opiskeluoikeudenOid: LocalizedString get() = tr("yki.opiskeluoikeudenOid")
        val arviointitilaLahetetty: LocalizedString
            get() = tr("yki.arviointitilaLahetetty")
        val koskiTiedonsiirtovirheet: LocalizedString
            get() = tr("yki.koskiTiedonsiirtovirheet")
        val naytaJson: LocalizedString get() = tr("yki.naytaJson")

        val henkiloOid: LocalizedString get() = tr("yki.henkiloOid")
        val eiOppijanumeroa: LocalizedString get() = tr("yki.eiOppijanumeroa")
        val katuosoite: LocalizedString get() = tr("yki.katuosoite")
        val postinumero: LocalizedString get() = tr("yki.postinumero")
        val postitoimipaikka: LocalizedString get() = tr("yki.postitoimipaikka")
        val maa: LocalizedString get() = tr("yki.maa")
        val todistuksenKieli: LocalizedString get() = tr("yki.todistuksenKieli")
        val jarjestaja: LocalizedString get() = tr("yki.jarjestaja")
        val arvioinninTila: LocalizedString get() = tr("yki.arvioinninTila")
        val tarkistusarvioinninSaapumispaiva: LocalizedString
            get() = tr("yki.tarkistusarvioinninSaapumispaiva")
        val tarkistusarvioinninAsiatunnus: LocalizedString
            get() = tr("yki.tarkistusarvioinninAsiatunnus")
        val tarkistusarvioinninKasittelypaiva: LocalizedString
            get() = tr("yki.tarkistusarvioinninKasittelypaiva")
        val tarkistusarvioinninHyvaksymispaiva: LocalizedString
            get() = tr("yki.tarkistusarvioinninHyvaksymispaiva")
        val tarkistusarvioidutOsakokeet: LocalizedString
            get() = tr("yki.tarkistusarvioidutOsakokeet")
        val perustelu: LocalizedString get() = tr("yki.perustelu")
        val naytaPerustelu: LocalizedString get() = tr("yki.naytaPerustelu")
        val hyvaksyttyEnnenHyvaksymispaivanKirjausta: LocalizedString
            get() = tr("yki.hyvaksyttyEnnenHyvaksymispaivanKirjausta")
        val viimeksiMuokattu: LocalizedString get() = tr("yki.viimeksiMuokattu")
        val koski: LocalizedString get() = tr("yki.koski")
        val koskiVirheet: LocalizedString get() = tr("yki.koskiVirheet")
        val kios: LocalizedString get() = tr("yki.kios")
        val kiosVirhe: LocalizedString get() = tr("yki.kiosVirhe")

        val tutkintopaivaAlkaen: LocalizedString get() = tr("yki.tutkintopaivaAlkaen")
        val tutkintopaivaPaattyen: LocalizedString
            get() = tr("yki.tutkintopaivaPaattyen")
        val tuontiaikaAlkaen: LocalizedString get() = tr("yki.tuontiaikaAlkaen")
        val tuontiaikaPaattyen: LocalizedString get() = tr("yki.tuontiaikaPaattyen")
        val naytaVersiohistoria: LocalizedString get() = tr("yki.naytaVersiohistoria")

        val hakusana: LocalizedString
            get() = tr("yki.hakusana")
        val vanhentuneetPiilotettu: LocalizedString
            get() = tr("yki.vanhentuneetPiilotettu")
        val piilotaVanhentuneet: LocalizedString
            get() = tr("yki.piilotaVanhentuneet")
        val taydennaHetut: LocalizedString get() = tr("yki.taydennaHetut")
        val taydennaHetutOhje: LocalizedString get() = tr("yki.taydennaHetutOhje")
        val hetutTaydennetaan: LocalizedString get() = tr("yki.hetutTaydennetaan")
        val odottavatHyvaksyntaa: LocalizedString
            get() = tr("yki.odottavatHyvaksyntaa")
        val merkitseHyvaksynta: LocalizedString
            get() = tr("yki.merkitseHyvaksynta")
        val hyvaksytytTarkistusarvioinnit: LocalizedString
            get() = tr("yki.hyvaksytytTarkistusarvioinnit")
        val korjaaHyvaksymispaiva: LocalizedString
            get() = tr("yki.korjaaHyvaksymispaiva")
        val siirtoaEiTehda: LocalizedString get() = tr("yki.siirtoaEiTehda")

        val suoritustaEdeltavaEiLaheteta: LocalizedString
            get() = tr("yki.suoritustaEdeltavaEiLaheteta")
        val saapunut: LocalizedString get() = tr("yki.saapunut")
        val kasitelty: LocalizedString get() = tr("yki.kasitelty")
        val hyvaksytty: LocalizedString get() = tr("yki.hyvaksytty")
        val saapunutAlkaen: LocalizedString get() = tr("yki.saapunutAlkaen")
        val saapunutPaattyen: LocalizedString get() = tr("yki.saapunutPaattyen")
        val kasiteltyAlkaen: LocalizedString get() = tr("yki.kasiteltyAlkaen")
        val kasiteltyPaattyen: LocalizedString get() = tr("yki.kasiteltyPaattyen")
        val hyvaksyttyAlkaen: LocalizedString get() = tr("yki.hyvaksyttyAlkaen")
        val hyvaksyttyPaattyen: LocalizedString get() = tr("yki.hyvaksyttyPaattyen")
        val arvosanaMuuttui: LocalizedString get() = tr("yki.arvosanaMuuttui")
        val arvosanaEiMuuttunut: LocalizedString get() = tr("yki.arvosanaEiMuuttunut")
        val onrEiYhteytta: LocalizedString
            get() =
                tr("yki.onrEiYhteytta")
        val ilmoittautumisenTiedot: LocalizedString get() =
            tr("yki.ilmoittautumisenTiedot")
        val oppijanumerorekisteri: LocalizedString get() = tr("yki.oppijanumerorekisteri")
        val varhaisinTutkintopaiva: LocalizedString get() = tr("yki.varhaisinTutkintopaiva")

        object Tilastot {
            val otsikko: LocalizedString get() = tr("yki.tilastot.otsikko")
            val lukumaara: LocalizedString get() = tr("yki.tilastot.lukumaara")
            val takaisinSuorituksiin: LocalizedString get() = tr("yki.tilastot.takaisinSuorituksiin")
            val ryhmittely: LocalizedString get() = tr("yki.tilastot.ryhmittely")
            val aikaryhmittely: LocalizedString get() = tr("yki.tilastot.aikaryhmittely")
            val eiAikaryhmittelya: LocalizedString get() = tr("yki.tilastot.eiAikaryhmittelya")
            val paivita: LocalizedString get() = tr("yki.tilastot.paivita")
            val eiSuorituksia: LocalizedString get() = tr("yki.tilastot.eiSuorituksia")
            val eiTarkistusarviointeja: LocalizedString get() = tr("yki.tilastot.eiTarkistusarviointeja")
            val takaisinTarkistusarviointeihin: LocalizedString
                get() = tr("yki.tilastot.takaisinTarkistusarviointeihin")
            val tila: LocalizedString get() = tr("yki.tilastot.tila")
            val tilaHyvaksytty: LocalizedString get() = tr("yki.tilastot.tilaHyvaksytty")
            val tilaOdottaaHyvaksyntaa: LocalizedString get() = tr("yki.tilastot.tilaOdottaaHyvaksyntaa")
            val kohde: LocalizedString get() = tr("yki.tilastot.kohde")
            val yhteensa: LocalizedString get() = tr("yki.tilastot.yhteensa")
            val eiMuuttunut: LocalizedString get() = tr("yki.tilastot.eiMuuttunut")
            val tarkistusarvioinnit: LocalizedString get() = tr("yki.tilastot.tarkistusarvioinnit")
            val ilmanOsakoetietoa: LocalizedString get() = tr("yki.tilastot.ilmanOsakoetietoa")
            val osakokeetYhteensa: LocalizedString get() = tr("yki.tilastot.osakokeetYhteensa")
            val riviEivatSummaudu: LocalizedString get() = tr("yki.tilastot.riviEivatSummaudu")
        }

        object Arviointitila {
            val ilmoittautunut: LocalizedString get() = tr("yki.arviointitila.ilmoittautunut")
            val ilmoittautuminenPeruttu: LocalizedString
                get() = tr("yki.arviointitila.ilmoittautuminenPeruttu")
            val eiSuoritusta: LocalizedString get() = tr("yki.arviointitila.eiSuoritusta")
            val suoritusArvioitavana: LocalizedString
                get() = tr("yki.arviointitila.suoritusArvioitavana")
            val arviointiValmis: LocalizedString
                get() = tr("yki.arviointitila.arviointiValmis")
            val suoritusTarkistusarvioitavana: LocalizedString
                get() = tr("yki.arviointitila.suoritusTarkistusarvioitavana")
            val tarkistusarviointiTehty: LocalizedString
                get() = tr("yki.arviointitila.tarkistusarviointiTehty")
            val tarkistusarviointiHyvaksytty: LocalizedString
                get() = tr("yki.arviointitila.tarkistusarviointiHyvaksytty")
        }

        object Suoritustulos {
            val suoritettu: LocalizedString get() = tr("yki.suoritustulos.suoritettu")
            val hylatty: LocalizedString get() = tr("yki.suoritustulos.hylatty")
            val keskeytetty: LocalizedString get() = tr("yki.suoritustulos.keskeytetty")
            val vilppi: LocalizedString get() = tr("yki.suoritustulos.vilppi")
            val eiSuoritusta: LocalizedString get() = tr("yki.suoritustulos.eiSuoritusta")
            val eiArvioitu: LocalizedString get() = tr("yki.suoritustulos.eiArvioitu")
        }

        object ArvioijaTila {
            val aktiivinen: LocalizedString get() = tr("yki.arvioijaTila.aktiivinen")
            val passivoitu: LocalizedString get() = tr("yki.arvioijaTila.passivoitu")
            val tulevaisuudessa: LocalizedString
                get() = tr("yki.arvioijaTila.tulevaisuudessa")
        }

        object Arvioija {
            val uusiArvioija: LocalizedString get() = tr("yki.arvioija.uusiArvioija")
            val haeHenkilonTiedot: LocalizedString
                get() = tr("yki.arvioija.haeHenkilonTiedot")
            val hakuOhjeOppijanumero: LocalizedString
                get() =
                    tr("yki.arvioija.hakuOhjeOppijanumero")
            val sukunimi: LocalizedString get() = tr("yki.arvioija.sukunimi")
            val etunimet: LocalizedString get() = tr("yki.arvioija.etunimet")
            val oppijanumero: LocalizedString get() = tr("yki.arvioija.oppijanumero")
            val sahkopostiosoite: LocalizedString
                get() = tr("yki.arvioija.sahkopostiosoite")
            val puhelinnumero: LocalizedString get() = tr("yki.arvioija.puhelinnumero")
            val katuosoite: LocalizedString get() = tr("yki.arvioija.katuosoite")
            val postinumero: LocalizedString get() = tr("yki.arvioija.postinumero")
            val postitoimipaikka: LocalizedString
                get() = tr("yki.arvioija.postitoimipaikka")
            val yhteystiedot: LocalizedString get() = tr("yki.arvioija.yhteystiedot")
            val rekisterimerkinta: LocalizedString
                get() = tr("yki.arvioija.rekisterimerkinta")
            val kaudenAlkupaiva: LocalizedString get() = tr("yki.arvioija.kaudenAlkupaiva")
            val kaudenPaattymispaiva: LocalizedString
                get() = tr("yki.arvioija.kaudenPaattymispaiva")
            val kaudenPaattymispaivaOhje: LocalizedString
                get() =
                    tr("yki.arvioija.kaudenPaattymispaivaOhje")
            val jatkorekisterointi: LocalizedString
                get() = tr("yki.arvioija.jatkorekisterointi")
            val ashaNumero: LocalizedString
                get() = tr("yki.arvioija.ashaNumero")
            val arviointioikeudet: LocalizedString
                get() = tr("yki.arvioija.arviointioikeudet")
            val arviointioikeudetOhje: LocalizedString
                get() =
                    tr("yki.arvioija.arviointioikeudetOhje")
            val tutkintokieli: LocalizedString get() = tr("yki.arvioija.tutkintokieli")
            val tallenna: LocalizedString get() = tr("yki.arvioija.tallenna")
            val muokkaa: LocalizedString get() = tr("yki.arvioija.muokkaa")
            val muokkaaArvioijaa: LocalizedString
                get() = tr("yki.arvioija.muokkaaArvioijaa")
            val tallennaMuutokset: LocalizedString
                get() = tr("yki.arvioija.tallennaMuutokset")
            val muutoksetTallennettu: LocalizedString
                get() = tr("yki.arvioija.muutoksetTallennettu")
            val peruuta: LocalizedString get() = tr("yki.arvioija.peruuta")
            val jorekisterissa: LocalizedString
                get() =
                    tr("yki.arvioija.joRekisterissa")
            val muokattuSamanaikaisesti: LocalizedString
                get() =
                    tr("yki.arvioija.muokattuSamanaikaisesti")
            val kausihistoria: LocalizedString
                get() = tr("yki.arvioija.arviointikaudet")
            val kirjattu: LocalizedString get() = tr("yki.arvioija.kirjattu")
            val kirjaaja: LocalizedString get() = tr("yki.arvioija.kirjaaja")
            val jarjestelma: LocalizedString get() = tr("yki.arvioija.jarjestelma")
            val eiMuutoshistoriaa: LocalizedString
                get() = tr("yki.arvioija.eiMuutoshistoriaa")
            val passivoi: LocalizedString get() = tr("yki.arvioija.passivoi")
            val passivoiVahvistus: LocalizedString
                get() =
                    tr("yki.arvioija.passivoiVahvistus")
            val passivoitu: LocalizedString
                get() = tr("yki.arvioija.passivoitu")
            val solkiinLahetetty: LocalizedString
                get() = tr("yki.arvioija.solkiinLahetetty")
            val solkiLahetysyritykset: LocalizedString
                get() = tr("yki.arvioija.solkiLahetysyritykset")
            val lahetaUudelleen: LocalizedString
                get() = tr("yki.arvioija.lahetaUudelleen")
            val lahetysjonossa: LocalizedString
                get() = tr("yki.arvioija.lahetysjonossa")
            val solkiTunnus: LocalizedString
                get() = tr("yki.arvioija.solkiTunnus")
            val solkiTunnusEiTiedossa: LocalizedString
                get() = tr("yki.arvioija.solkiTunnusEiTiedossa")
            val lahetysOnnistui: LocalizedString
                get() = tr("yki.arvioija.lahetysOnnistui")
            val lahetysEpaonnistui: LocalizedString
                get() = tr("yki.arvioija.lahetysEpaonnistui")
            val lahetysEiKaytossa: LocalizedString
                get() =
                    tr("yki.arvioija.lahetysEiKaytossa")
            val kausiPaattynyt: LocalizedString
                get() =
                    tr("yki.arvioija.kausiPaattynyt")
            val joPassivoitu: LocalizedString
                get() =
                    tr("yki.arvioija.joPassivoitu")
            val automaattilahetysEiKaytossa: LocalizedString
                get() =
                    tr("yki.arvioija.automaattilahetysEiKaytossa")
            val kirjoitusEiKaytossa: LocalizedString
                get() =
                    tr("yki.arvioija.kirjoitusEiKaytossa")
            val tallennettu: LocalizedString
                get() = tr("yki.arvioija.tallennettu")
            val turvakielto: LocalizedString
                get() =
                    tr("yki.arvioija.turvakielto")
            val turvakieltoEiTiedossa: LocalizedString
                get() =
                    tr("yki.arvioija.turvakieltoEiTiedossa")
            val onrPassivoitu: LocalizedString
                get() = tr("yki.arvioija.onrPassivoitu")
            val eiYksiloity: LocalizedString
                get() =
                    tr("yki.arvioija.eiYksiloity")
            val onrEiVastannut: LocalizedString
                get() =
                    tr("yki.arvioija.onrEiVastannut")
            val eiLoydy: LocalizedString get() = tr("yki.arvioija.eiLoydy")
            val eiLoytynytOnrista: LocalizedString
                get() =
                    tr("yki.arvioija.eiLoytynytOnrista")
            val takaisinListaan: LocalizedString
                get() = tr("yki.arvioija.takaisinListaan")

            object Kausi {
                val uusi: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.uusi")
                val muokkaa: LocalizedString get() = tr("yki.arvioija.arviointikausi.muokkaa")
                val passivoi: LocalizedString get() = tr("yki.arvioija.arviointikausi.passivoi")
                val poista: LocalizedString get() = tr("yki.arvioija.arviointikausi.poista")
                val peruuta: LocalizedString get() = tr("yki.arvioija.arviointikausi.peruuta")
                val tallenna: LocalizedString get() = tr("yki.arvioija.arviointikausi.tallenna")
                val toiminnot: LocalizedString get() = tr("yki.arvioija.arviointikausi.toiminnot")
                val toimenpide: LocalizedString get() = tr("yki.arvioija.arviointikausi.toimenpide")
                val lisays: LocalizedString get() = tr("yki.arvioija.arviointikausi.toimenpide.lisays")
                val muokkaus: LocalizedString get() =
                    tr("yki.arvioija.arviointikausi.toimenpide.muokkaus")
                val passivointi: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.toimenpide.passivointi")
                val poisto: LocalizedString get() = tr("yki.arvioija.arviointikausi.toimenpide.poisto")
                val tallennus: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.toimenpide.tallennus")
                val eiKausia: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.eiKausia")
                val muokkaaOtsikko: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.muokkaaOtsikko")
                val naytaMuutoshistoria: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.naytaMuutoshistoria")
                val poistaVahvistus: LocalizedString
                    get() =
                        tr("yki.arvioija.kausi.poistaVahvistus")
                val passivoiVahvistus: LocalizedString
                    get() =
                        tr("yki.arvioija.kausi.passivoiVahvistus")
                val lisatty: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.lisatty")
                val paivitetty: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.paivitetty")
                val passivoitu: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.passivoitu")
                val poistettu: LocalizedString
                    get() = tr("yki.arvioija.arviointikausi.poistettu")
                val eiAktiivinen: LocalizedString
                    get() =
                        tr("yki.arvioija.kausi.eiAktiivinen")
                val viimeistaEiVoiPoistaa: LocalizedString
                    get() =
                        tr("yki.arvioija.kausi.viimeistaEiVoiPoistaa")
            }
        }

        object Taso {
            val perustaso: LocalizedString get() = tr("yki.taso.perustaso")
            val keskitaso: LocalizedString get() = tr("yki.taso.keskitaso")
            val ylinTaso: LocalizedString get() = tr("yki.taso.ylinTaso")
        }

        object Kieli {
            val suomi: LocalizedString get() = tr("yki.kieli.suomi")
            val ruotsi: LocalizedString get() = tr("yki.kieli.ruotsi")
            val englanti: LocalizedString get() = tr("yki.kieli.englanti")
            val saksa: LocalizedString get() = tr("yki.kieli.saksa")
            val ranska: LocalizedString get() = tr("yki.kieli.ranska")
            val italia: LocalizedString get() = tr("yki.kieli.italia")
            val venaja: LocalizedString get() = tr("yki.kieli.venaja")
            val pohjoissaame: LocalizedString get() = tr("yki.kieli.pohjoissaame")
            val espanja: LocalizedString get() = tr("yki.kieli.espanja")
            val ruotsiVanha: LocalizedString get() = tr("yki.kieli.ruotsiVanha")
            val kaupallinenEnglanti: LocalizedString
                get() = tr("yki.kieli.kaupallinenEnglanti")
            val tekninenEnglanti: LocalizedString get() = tr("yki.kieli.tekninenEnglanti")
        }

        object Sarake {
            val oppijanumero: LocalizedString get() = tr("yki.sarake.oppijanumero")
            val anonymisoitu: LocalizedString get() = tr("yki.sarake.anonymisoitu")
            val sukunimi: LocalizedString get() = tr("yki.sarake.sukunimi")
            val etunimi: LocalizedString get() = tr("yki.sarake.etunimi")
            val etunimet: LocalizedString get() = tr("yki.sarake.etunimet")
            val sukupuoli: LocalizedString get() = tr("yki.sarake.sukupuoli")
            val henkilotunnus: LocalizedString get() = tr("yki.sarake.henkilotunnus")
            val kansalaisuus: LocalizedString get() = tr("yki.sarake.kansalaisuus")
            val osoite: LocalizedString get() = tr("yki.sarake.osoite")
            val sahkoposti: LocalizedString get() = tr("yki.sarake.sahkoposti")
            val puhelinnumero: LocalizedString get() = tr("yki.sarake.puhelinnumero")
            val tutkintopaiva: LocalizedString get() = tr("yki.sarake.tutkintopaiva")
            val tutkintokieli: LocalizedString get() = tr("yki.sarake.tutkintokieli")
            val tutkintotaso: LocalizedString get() = tr("yki.sarake.tutkintotaso")
            val tutkintovuosi: LocalizedString get() = tr("yki.sarake.tutkintovuosi")
            val kieli: LocalizedString get() = tr("yki.sarake.kieli")
            val taso: LocalizedString get() = tr("yki.sarake.taso")
            val jarjestajanOid: LocalizedString get() = tr("yki.sarake.jarjestajanOid")
            val jarjestajanNimi: LocalizedString get() = tr("yki.sarake.jarjestajanNimi")
            val arviointitila: LocalizedString get() = tr("yki.sarake.arviointitila")
            val suoritustulos: LocalizedString get() = tr("yki.sarake.suoritustulos")
            val arviointipaiva: LocalizedString get() = tr("yki.sarake.arviointipaiva")
            val tekstinYmmartaminen: LocalizedString
                get() = tr("yki.sarake.tekstinYmmartaminen")
            val kirjoittaminen: LocalizedString get() = tr("yki.sarake.kirjoittaminen")
            val puheenYmmartaminen: LocalizedString
                get() = tr("yki.sarake.puheenYmmartaminen")
            val puhuminen: LocalizedString get() = tr("yki.sarake.puhuminen")
            val rakenteetJaSanasto: LocalizedString
                get() = tr("yki.sarake.rakenteetJaSanasto")
            val yleisarvosana: LocalizedString get() = tr("yki.sarake.yleisarvosana")
            val todistuskieli: LocalizedString get() = tr("yki.sarake.todistuskieli")
            val tilaLahetetty: LocalizedString get() = tr("yki.sarake.tilaLahetetty")
            val opiskeluoikeusOid: LocalizedString get() = tr("yki.sarake.opiskeluoikeusOid")
            val solkiTunniste: LocalizedString get() = tr("yki.sarake.solkiTunniste")
            val versio: LocalizedString get() = tr("yki.sarake.versio")
            val tila: LocalizedString get() = tr("yki.sarake.tila")
            val tasot: LocalizedString get() = tr("yki.sarake.tasot")
            val kaudenAlkupaiva: LocalizedString get() = tr("yki.sarake.kaudenAlkupaiva")
            val kaudenPaattymispaiva: LocalizedString
                get() = tr("yki.sarake.kaudenPaattymispaiva")
            val jatkorekisterointi: LocalizedString
                get() = tr("yki.sarake.jatkorekisterointi")
            val rekisteriintuontiaika: LocalizedString
                get() = tr("yki.sarake.rekisteriintuontiaika")
            val ensimmainenRekisterointipaiva: LocalizedString
                get() = tr("yki.sarake.ensimmainenRekisterointipaiva")
            val ashaNumero: LocalizedString get() = tr("yki.sarake.ashaNumero")
            val solkiTila: LocalizedString get() = tr("yki.sarake.solkiTila")
            val muokattu: LocalizedString get() = tr("yki.sarake.muokattu")
            val asiatunnus: LocalizedString get() = tr("yki.sarake.asiatunnus")
            val saapunut: LocalizedString get() = tr("yki.sarake.saapunut")
            val kasitelty: LocalizedString get() = tr("yki.sarake.kasitelty")
            val hyvaksytty: LocalizedString get() = tr("yki.sarake.hyvaksytty")
            val osat: LocalizedString get() = tr("yki.sarake.osat")
            val muuttuneet: LocalizedString get() = tr("yki.sarake.muuttuneet")
            val tarkistusarvioinninSaapumispaiva: LocalizedString
                get() =
                    tr("yki.sarake.tarkistusarvioinninSaapumispaiva")
            val tarkistusarvioinninKasittelypaiva: LocalizedString
                get() =
                    tr("yki.sarake.tarkistusarvioinninKasittelypaiva")
            val tarkistusarviointiHyvaksytty: LocalizedString
                get() = tr("yki.sarake.tarkistusarviointiHyvaksytty")
            val tarkistusarvioidutOsakokeet: LocalizedString
                get() = tr("yki.sarake.tarkistusarvioidutOsakokeet")
            val arvosanaMuuttuiOsakokeet: LocalizedString
                get() = tr("yki.sarake.arvosanaMuuttuiOsakokeet")
            val suorituksenTunniste: LocalizedString
                get() = tr("yki.sarake.suorituksenTunniste")
            val virhe: LocalizedString get() = tr("yki.sarake.virhe")
            val aikaleima: LocalizedString get() = tr("yki.sarake.aikaleima")
            val pyynto: LocalizedString get() = tr("yki.sarake.pyynto")
            val piilotus: LocalizedString get() = tr("yki.sarake.piilotus")
        }

        object Arvioijahakemus {
            val otsikko: LocalizedString get() = tr("yki.arvioijahakemus.otsikko")
            val tarkistettavienKuvaus: LocalizedString get() = tr("yki.arvioijahakemus.tarkistettavienKuvaus")
            val eiTarkistettavia: LocalizedString get() = tr("yki.arvioijahakemus.eiTarkistettavia")
            val keskeneraisetOtsikko: LocalizedString get() = tr("yki.arvioijahakemus.keskeneraisetOtsikko")
            val keskeneraistenKuvaus: LocalizedString get() = tr("yki.arvioijahakemus.keskeneraistenKuvaus")
            val linkki: LocalizedString get() = tr("yki.arvioijahakemus.linkki")
            val hakemus: LocalizedString get() = tr("yki.arvioijahakemus.hakemus")
            val henkilo: LocalizedString get() = tr("yki.arvioijahakemus.henkilo")
            val nimi: LocalizedString get() = tr("yki.arvioijahakemus.nimi")
            val haettu: LocalizedString get() = tr("yki.arvioijahakemus.haettu")
            val tarkista: LocalizedString get() = tr("yki.arvioijahakemus.tarkista")
            val haeUudet: LocalizedString get() = tr("yki.arvioijahakemus.haeUudet")
            val hakuEpaonnistui: LocalizedString get() = tr("yki.arvioijahakemus.hakuEpaonnistui")
            val koulutettavienLahetysEpaonnistui: LocalizedString
                get() = tr("yki.arvioijahakemus.koulutettavienLahetysEpaonnistui")
            val tila: LocalizedString get() = tr("yki.arvioijahakemus.tila")
            val syy: LocalizedString get() = tr("yki.arvioijahakemus.syy")
            val kasitelty: LocalizedString get() = tr("yki.arvioijahakemus.kasitelty")

            fun hakuValmis(
                tarkistettavia: Long,
                virheellisia: Long,
            ) = tr("yki.arvioijahakemus.hakuValmis")
                .interpolate("tarkistettavia" to tarkistettavia, "virheellisia" to virheellisia)

            object Maksu {
                val otsikko: LocalizedString get() = tr("yki.arvioijahakemus.maksu.otsikko")
                val maksettu: LocalizedString get() = tr("yki.arvioijahakemus.maksu.maksettu")
                val avoinna: LocalizedString get() = tr("yki.arvioijahakemus.maksu.avoinna")
                val eraantynyt: LocalizedString get() = tr("yki.arvioijahakemus.maksu.eraantynyt")
                val eiLaskua: LocalizedString get() = tr("yki.arvioijahakemus.maksu.eiLaskua")
                val eiTiedossa: LocalizedString get() = tr("yki.arvioijahakemus.maksu.eiTiedossa")
                val erapaiva: LocalizedString get() = tr("yki.arvioijahakemus.maksu.erapaiva")
                val eiMaksettuVaroitus: LocalizedString get() = tr("yki.arvioijahakemus.maksu.eiMaksettuVaroitus")
            }

            object Tarkistus {
                val otsikko: LocalizedString get() = tr("yki.arvioijahakemus.tarkistus.otsikko")
                val ohje: LocalizedString get() = tr("yki.arvioijahakemus.tarkistus.ohje")
                val vahvista: LocalizedString get() = tr("yki.arvioijahakemus.tarkistus.vahvista")
                val alkupaivaPakollinen: LocalizedString get() = tr("yki.arvioijahakemus.tarkistus.alkupaivaPakollinen")
                val ashaPakollinen: LocalizedString get() = tr("yki.arvioijahakemus.tarkistus.ashaPakollinen")
                val joKasittelyssa: LocalizedString get() = tr("yki.arvioijahakemus.tarkistus.joKasittelyssa")
                val henkilotiedotEpaonnistui: LocalizedString
                    get() = tr("yki.arvioijahakemus.tarkistus.henkilotiedotEpaonnistui")
            }

            object Tila {
                val kasitelty: LocalizedString get() = tr("yki.arvioijahakemus.tila.kasitelty")
                val odottaaYksilointia: LocalizedString get() = tr("yki.arvioijahakemus.tila.odottaaYksilointia")
                val kesken: LocalizedString get() = tr("yki.arvioijahakemus.tila.kesken")
            }

            object Virheet {
                val otsikko: LocalizedString get() = tr("yki.arvioijahakemus.virheet.otsikko")
                val kuvausTarkistettavaksi: LocalizedString get() =
                    tr(
                        "yki.arvioijahakemus.virheet.kuvausTarkistettavaksi",
                    )
                val eiRiveja: LocalizedString get() = tr("yki.arvioijahakemus.virheet.eiRiveja")
                val virheet: LocalizedString get() = tr("yki.arvioijahakemus.virheet.virheet")
                val ensimmainenYritys: LocalizedString get() = tr("yki.arvioijahakemus.virheet.ensimmainenYritys")
                val viimeisinYritys: LocalizedString get() = tr("yki.arvioijahakemus.virheet.viimeisinYritys")
                val yrityksia: LocalizedString get() = tr("yki.arvioijahakemus.virheet.yrityksia")
            }

            object Virhe {
                val virheellinenRakenne: LocalizedString get() = tr("yki.arvioijahakemus.virhe.virheellinenRakenne")
                val tuntematonVaihtoehto: LocalizedString get() = tr("yki.arvioijahakemus.virhe.tuntematonVaihtoehto")
                val eiKielia: LocalizedString get() = tr("yki.arvioijahakemus.virhe.eiKielia")
                val kieleltaPuuttuuTaso: LocalizedString get() = tr("yki.arvioijahakemus.virhe.kieleltaPuuttuuTaso")
                val vaaraTietotyyppi: LocalizedString get() = tr("yki.arvioijahakemus.virhe.vaaraTietotyyppi")
                val validointivirhe: LocalizedString get() = tr("yki.arvioijahakemus.virhe.validointivirhe")
                val henkiloaEiLoydy: LocalizedString get() = tr("yki.arvioijahakemus.virhe.henkiloaEiLoydy")
            }
        }
    }

    object Koto {
        object Suorituskerta {
            val ensisuoritus: LocalizedString get() = tr("koto.suorituskerta.ensisuoritus")
            val keskenerainen: LocalizedString get() = tr("koto.suorituskerta.keskenerainen")

            fun uusinta(count: Long) = tr("koto.suorituskerta.uusinta").interpolate("count" to count)
        }

        val henkilotiedot: LocalizedString get() = tr("koto.henkilotiedot")
        val tutkinnonTiedot: LocalizedString get() = tr("koto.tutkinnonTiedot")
        val arviointi: LocalizedString get() = tr("koto.arviointi")
        val integraatiot: LocalizedString get() = tr("koto.integraatiot")
        val suodata: LocalizedString get() = tr("koto.suodata")
        val suoritustenTuonninVirheet: LocalizedString
            get() = tr("koto.suoritustenTuonninVirheet")
        val lataaCsv: LocalizedString get() = tr("koto.lataaCsv")
        val suorituksiaYhteensa: LocalizedString get() = tr("koto.suorituksiaYhteensa")
        val virheitaYhteensa: LocalizedString get() = tr("koto.virheitaYhteensa")
        val virheenLisatiedot: LocalizedString get() = tr("koto.virheenLisatiedot")
        val naytaLisatiedot: LocalizedString get() = tr("koto.naytaLisatiedot")
        val kesken: LocalizedString get() = tr("koto.kesken")
        val kurssi: LocalizedString get() = tr("koto.kurssi")
        val jarjestaja: LocalizedString get() = tr("koto.jarjestaja")
        val tehtavapaketti: LocalizedString get() = tr("koto.tehtavapaketti")
        val viimeksiMuokattu: LocalizedString get() = tr("koto.viimeksiMuokattu")
        val suoritusaikaAlkaen: LocalizedString get() = tr("koto.suoritusaikaAlkaen")
        val suoritusaikaPaattyen: LocalizedString get() = tr("koto.suoritusaikaPaattyen")
        val hakusana: LocalizedString
            get() = tr("koto.hakusana")

        val tehtavapankki: LocalizedString get() = tr("koto.tehtavapankki")
        val eiTehtavapaketteja: LocalizedString get() = tr("koto.eiTehtavapaketteja")
        val siirretty: LocalizedString get() = tr("koto.siirretty")
        val koko: LocalizedString get() = tr("koto.koko")
        val sisalto: LocalizedString get() = tr("koto.sisalto")
        val naytaSisalto: LocalizedString get() = tr("koto.naytaSisalto")
        val lataaXml: LocalizedString get() = tr("koto.lataaXml")
        val lataa: LocalizedString get() = tr("koto.lataa")
        val paketissaEiRyhmia: LocalizedString get() = tr("koto.paketissaEiRyhmia")
        val eiTehtavia: LocalizedString get() = tr("koto.eiTehtavia")
        val tehtavanTunniste: LocalizedString get() = tr("koto.tehtavanTunniste")
        val vastausvaihtoehdot: LocalizedString get() = tr("koto.vastausvaihtoehdot")
        val liitetiedostot: LocalizedString get() = tr("koto.liitetiedostot")
        val metadata: LocalizedString get() = tr("koto.metadata")
        val nimeton: LocalizedString get() = tr("koto.nimeton")
        val tyhjaNimi: LocalizedString get() = tr("koto.tyhjaNimi")
        val lahdejarjestelma: LocalizedString get() = tr("koto.lahdejarjestelma")
        val lahdeId: LocalizedString get() = tr("koto.lahdeId")
        val versio: LocalizedString get() = tr("koto.versio")
        val lahdeversio: LocalizedString get() = tr("koto.lahdeversio")
        val kieli: LocalizedString get() = tr("koto.kieli")
        val kurssinAlku: LocalizedString get() = tr("koto.kurssinAlku")
        val lahdeGeneroitu: LocalizedString get() = tr("koto.lahdeGeneroitu")
        val ladattu: LocalizedString get() = tr("koto.ladattu")
        val xmlTiedosto: LocalizedString get() = tr("koto.xmlTiedosto")
        val versioLabel: LocalizedString get() = tr("koto.versioLabel")
        val generoituLabel: LocalizedString get() = tr("koto.generoituLabel")
        val varhaisinSuorituspaiva: LocalizedString get() = tr("koto.varhaisinSuorituspaiva")

        object Sarake {
            val oppijanumero: LocalizedString get() = tr("koto.sarake.oppijanumero")
            val sukunimi: LocalizedString get() = tr("koto.sarake.sukunimi")
            val etunimet: LocalizedString get() = tr("koto.sarake.etunimet")
            val kutsumanimi: LocalizedString get() = tr("koto.sarake.kutsumanimi")
            val sahkoposti: LocalizedString get() = tr("koto.sarake.sahkoposti")
            val kurssinId: LocalizedString get() = tr("koto.sarake.kurssinId")
            val kurssinNimi: LocalizedString get() = tr("koto.sarake.kurssinNimi")
            val testikieli: LocalizedString get() = tr("koto.sarake.testikieli")
            val oppilaitosOid: LocalizedString get() = tr("koto.sarake.oppilaitosOid")
            val oppilaitos: LocalizedString get() = tr("koto.sarake.oppilaitos")
            val opettajanSahkoposti: LocalizedString
                get() = tr("koto.sarake.opettajanSahkoposti")
            val suoritusaika: LocalizedString get() = tr("koto.sarake.suoritusaika")
            val luetunYmmartaminen: LocalizedString
                get() = tr("koto.sarake.luetunYmmartaminen")
            val kuullunYmmartaminen: LocalizedString
                get() = tr("koto.sarake.kuullunYmmartaminen")
            val puhe: LocalizedString get() = tr("koto.sarake.puhe")
            val kirjoittaminen: LocalizedString get() = tr("koto.sarake.kirjoittaminen")
            val uusintasuoritus: LocalizedString get() = tr("koto.sarake.uusintasuoritus")
            val henkilotunnus: LocalizedString get() = tr("koto.sarake.henkilotunnus")
            val nimi: LocalizedString get() = tr("koto.sarake.nimi")
            val organisaatio: LocalizedString get() = tr("koto.sarake.organisaatio")
            val opettajanSahkopostiosoite: LocalizedString
                get() = tr("koto.sarake.opettajanSahkopostiosoite")
            val virheenLuontiaika: LocalizedString
                get() = tr("koto.sarake.virheenLuontiaika")
            val virheviesti: LocalizedString get() = tr("koto.sarake.virheviesti")
            val ratkaisuehdotus: LocalizedString get() = tr("koto.sarake.ratkaisuehdotus")
            val valmis: LocalizedString get() = tr("koto.sarake.valmis")
        }

        object Tehtavatyyppi {
            val monivalinta: LocalizedString get() = tr("koto.tehtavatyyppi.monivalinta")
            val tosiEpatosi: LocalizedString get() = tr("koto.tehtavatyyppi.tosiEpatosi")
            val lyhytVastaus: LocalizedString get() = tr("koto.tehtavatyyppi.lyhytVastaus")
            val numeerinenVastaus: LocalizedString
                get() = tr("koto.tehtavatyyppi.numeerinenVastaus")
            val essee: LocalizedString get() = tr("koto.tehtavatyyppi.essee")
            val yhdistaminen: LocalizedString get() = tr("koto.tehtavatyyppi.yhdistaminen")
            val cloze: LocalizedString
                get() = tr("koto.tehtavatyyppi.cloze")
            val lasku: LocalizedString get() = tr("koto.tehtavatyyppi.lasku")
            val monivalintaLasku: LocalizedString
                get() = tr("koto.tehtavatyyppi.monivalintaLasku")
            val yksinkertainenLasku: LocalizedString
                get() = tr("koto.tehtavatyyppi.yksinkertainenLasku")
            val ohjeteksti: LocalizedString get() = tr("koto.tehtavatyyppi.ohjeteksti")
            val vetaPudotaTeksti: LocalizedString
                get() = tr("koto.tehtavatyyppi.vetaPudotaTeksti")
            val vetaPudotaMerkit: LocalizedString
                get() = tr("koto.tehtavatyyppi.vetaPudotaMerkit")
            val vetaPudotaKuva: LocalizedString
                get() = tr("koto.tehtavatyyppi.vetaPudotaKuva")
            val valitsePuuttuvat: LocalizedString
                get() = tr("koto.tehtavatyyppi.valitsePuuttuvat")
            val satunnais: LocalizedString get() = tr("koto.tehtavatyyppi.satunnais")
            val satunnainenLyhytYhdistaminen: LocalizedString
                get() = tr("koto.tehtavatyyppi.satunnainenLyhytYhdistaminen")
            val puuttuvaTyyppi: LocalizedString get() = tr("koto.tehtavatyyppi.puuttuvaTyyppi")
            val aaninauhoitus: LocalizedString get() = tr("koto.tehtavatyyppi.aaninauhoitus")
            val aaniVideonauhoitus: LocalizedString
                get() = tr("koto.tehtavatyyppi.aaniVideonauhoitus")
            val hahmonsovitus: LocalizedString get() = tr("koto.tehtavatyyppi.hahmonsovitus")
            val kemiallinenKaava: LocalizedString
                get() = tr("koto.tehtavatyyppi.kemiallinenKaava")
            val ohjelmointi: LocalizedString get() = tr("koto.tehtavatyyppi.ohjelmointi")
            val stack: LocalizedString
                get() = tr("koto.tehtavatyyppi.stack")
            val jarjestaminen: LocalizedString
                get() = tr("koto.tehtavatyyppi.jarjestaminen")
            val yhdistelma: LocalizedString get() = tr("koto.tehtavatyyppi.yhdistelma")
            val kaava: LocalizedString get() = tr("koto.tehtavatyyppi.kaava")
            val aukko: LocalizedString get() = tr("koto.tehtavatyyppi.aukko")
            val saannollinenLauseke: LocalizedString
                get() = tr("koto.tehtavatyyppi.saannollinenLauseke")
            val puhetehtava: LocalizedString
                get() = tr("koto.tehtavatyyppi.puhetehtava")
            val ristikko: LocalizedString get() = tr("koto.tehtavatyyppi.ristikko")
            val piirto: LocalizedString get() = tr("koto.tehtavatyyppi.piirto")
        }

        object Kieli {
            val fin: LocalizedString get() = tr("koto.kieli.fin")
            val swe: LocalizedString get() = tr("koto.kieli.swe")
            val eng: LocalizedString get() = tr("koto.kieli.eng")
            val rus: LocalizedString get() = tr("koto.kieli.rus")
            val est: LocalizedString get() = tr("koto.kieli.est")
            val ara: LocalizedString get() = tr("koto.kieli.ara")
            val fas: LocalizedString get() = tr("koto.kieli.fas")
            val som: LocalizedString get() = tr("koto.kieli.som")
            val ukr: LocalizedString get() = tr("koto.kieli.ukr")
        }

        object Metatieto {
            val piilotettu: LocalizedString get() = tr("koto.metatieto.piilotettu")
            val vainYksiVastaus: LocalizedString
                get() = tr("koto.metatieto.vainYksiVastaus")
            val rangaistuskerroin: LocalizedString
                get() = tr("koto.metatieto.rangaistuskerroin")
            val oletuspistemaara: LocalizedString
                get() = tr("koto.metatieto.oletuspistemaara")
            val sekoitaVastaukset: LocalizedString
                get() = tr("koto.metatieto.sekoitaVastaukset")
            val vastauksenNumeroiminen: LocalizedString
                get() = tr("koto.metatieto.vastauksenNumeroiminen")
            val palauteOikeasta: LocalizedString
                get() = tr("koto.metatieto.palauteOikeasta")
            val yleispalaute: LocalizedString get() = tr("koto.metatieto.yleispalaute")
            val palauteVaarasta: LocalizedString
                get() = tr("koto.metatieto.palauteVaarasta")
            val naytaVakioOhje: LocalizedString get() = tr("koto.metatieto.naytaVakioOhje")
            val palauteOsittain: LocalizedString
                get() = tr("koto.metatieto.palauteOsittain")
            val vastausmuoto: LocalizedString get() = tr("koto.metatieto.vastausmuoto")
            val vastauskentanRivimaara: LocalizedString
                get() = tr("koto.metatieto.vastauskentanRivimaara")
            val vastausPakollinen: LocalizedString
                get() = tr("koto.metatieto.vastausPakollinen")
            val vastauspohja: LocalizedString get() = tr("koto.metatieto.vastauspohja")
            val sanamaaranEnimmais: LocalizedString
                get() = tr("koto.metatieto.sanamaaranEnimmais")
            val sanamaaranVahimmais: LocalizedString
                get() = tr("koto.metatieto.sanamaaranVahimmais")
            val liitteidenMaara: LocalizedString
                get() = tr("koto.metatieto.liitteidenMaara")
            val vaadittavatLiitteet: LocalizedString
                get() = tr("koto.metatieto.vaadittavatLiitteet")
            val tiedostonEnimmaiskoko: LocalizedString
                get() = tr("koto.metatieto.tiedostonEnimmaiskoko")
            val eiAanenSuodattimia: LocalizedString
                get() = tr("koto.metatieto.eiAanenSuodattimia")
            val litteroija: LocalizedString
                get() = tr("koto.metatieto.litteroija")
            val koodausMuunnos: LocalizedString get() = tr("koto.metatieto.koodausMuunnos")
            val aanisoittimenTeema: LocalizedString
                get() = tr("koto.metatieto.aanisoittimenTeema")
            val videosoittimenTeema: LocalizedString
                get() = tr("koto.metatieto.videosoittimenTeema")
            val opiskelijanSoitin: LocalizedString
                get() = tr("koto.metatieto.opiskelijanSoitin")
            val opettajanSoitin: LocalizedString
                get() = tr("koto.metatieto.opettajanSoitin")
            val aikaraja: LocalizedString get() = tr("koto.metatieto.aikaraja")
            val vanhentumispaivat: LocalizedString
                get() = tr("koto.metatieto.vanhentumispaivat")
            val tunnisteet: LocalizedString get() = tr("koto.metatieto.tunnisteet")
            val turvallinenTallennus: LocalizedString
                get() = tr("koto.metatieto.turvallinenTallennus")
            val kayttotarkoitus: LocalizedString
                get() = tr("koto.metatieto.kayttotarkoitus")
            val arviointiohjeet: LocalizedString
                get() = tr("koto.metatieto.arviointiohjeet")
        }
    }

    object Time {
        val juuriNyt: LocalizedString get() = tr("time.juuriNyt")
        val eilen: LocalizedString get() = tr("time.eilen")

        fun minuuttiaSitten(count: Long) = tr("time.minuuttiaSitten").interpolate("count" to count)

        fun tuntiaSitten(count: Long) = tr("time.tuntiaSitten").interpolate("count" to count)

        fun paivaaSitten(count: Long) = tr("time.paivaaSitten").interpolate("count" to count)
    }

    object Filter {
        val aikarajausPrefix: LocalizedString get() = tr("filter.aikarajausPrefix")
        val rekisteriintuontiaikaPrefix: LocalizedString get() = tr("filter.rekisteriintuontiaikaPrefix")
        val rajaaNaytettavat: LocalizedString get() = tr("filter.rajaaNaytettavat")
        val tiedonRajaus: LocalizedString get() = tr("filter.tiedonRajaus")
        val rajaa: LocalizedString get() = tr("filter.rajaa")
        val peruuta: LocalizedString get() = tr("filter.peruuta")
        val poistaRajaukset: LocalizedString get() = tr("filter.poistaRajaukset")
        val kaikki: LocalizedString get() = tr("filter.kaikki")
        val kylla: LocalizedString get() = tr("filter.kylla")
        val ei: LocalizedString get() = tr("filter.ei")
        val piilotaHenkilotiedot: LocalizedString get() =
            tr("filter.piilotaHenkilotiedot")
        val henkilotiedotPiilotettu: LocalizedString
            get() = tr("filter.henkilotiedotPiilotettu")
        val naytettavatSuoritukset: LocalizedString
            get() = tr("filter.naytettavatSuoritukset")
        val valmiit: LocalizedString get() = tr("filter.valmiit")
        val keskeneraiset: LocalizedString get() = tr("filter.keskeneraiset")
        val suorituskerrat: LocalizedString get() = tr("filter.suorituskerrat")
        val vainUusintasuoritukset: LocalizedString
            get() = tr("filter.vainUusintasuoritukset")
        val viimeisinSuorituskerta: LocalizedString
            get() = tr("filter.viimeisinSuorituskerta")
    }

    object Form {
        val tarkistaTiedot: LocalizedString get() = tr("form.tarkistaTiedot")
    }

    object Toiminto {
        val kopioi: LocalizedString get() = tr("toiminto.kopioi")
        val kopioitu: LocalizedString get() = tr("toiminto.kopioitu")
        val nayta: LocalizedString get() = tr("toiminto.nayta")
        val palauta: LocalizedString get() = tr("toiminto.palauta")
        val piilota: LocalizedString get() = tr("toiminto.piilota")
        val sulje: LocalizedString get() = tr("toiminto.sulje")
    }

    object Sukupuoli {
        val mies: LocalizedString get() = tr("sukupuoli.mies")
        val nainen: LocalizedString get() = tr("sukupuoli.nainen")
        val eiTiedossa: LocalizedString get() = tr("sukupuoli.eiTiedossa")
    }

    object Ohje {
        val painike: LocalizedString get() = tr("ohje.painike")
        val oletus: LocalizedString get() = tr("ohje.oletus")
        val etusivu: LocalizedString get() = tr("ohje.etusivu")

        object Yki {
            val suoritukset: LocalizedString get() = tr("ohje.yki.suoritukset")
            val suoritus: LocalizedString get() = tr("ohje.yki.suoritus")
            val tarkistusarvioinnit: LocalizedString get() = tr("ohje.yki.tarkistusarvioinnit")
            val arvioijat: LocalizedString get() = tr("ohje.yki.arvioijat")
            val arvioija: LocalizedString get() = tr("ohje.yki.arvioija")
            val arvioijaLomake: LocalizedString get() = tr("ohje.yki.arvioijaLomake")
            val kausiLomake: LocalizedString get() = tr("ohje.yki.kausiLomake")
            val arvioijahakemukset: LocalizedString get() = tr("ohje.yki.arvioijahakemukset")
            val arvioijahakemusVirheet: LocalizedString get() = tr("ohje.yki.arvioijahakemusVirheet")
        }

        object Vkt {
            val suoritukset: LocalizedString get() = tr("ohje.vkt.suoritukset")
            val erinomainen: LocalizedString get() = tr("ohje.vkt.erinomainen")
            val hyvaJaTyydyttava: LocalizedString get() = tr("ohje.vkt.hyvaJaTyydyttava")
            val uusintaoikeudet: LocalizedString get() = tr("ohje.vkt.uusintaoikeudet")
        }

        object Koto {
            val suoritukset: LocalizedString get() = tr("ohje.koto.suoritukset")
            val suoritus: LocalizedString get() = tr("ohje.koto.suoritus")
            val virheet: LocalizedString get() = tr("ohje.koto.virheet")
            val tehtavapankki: LocalizedString get() = tr("ohje.koto.tehtavapankki")
            val tehtavapaketti: LocalizedString get() = tr("ohje.koto.tehtavapaketti")
        }
    }
}

private fun tr(key: String): LocalizedString {
    UiTextRegistry.record(key)
    return LocalizedString.withTolgeeKey(key)
}
