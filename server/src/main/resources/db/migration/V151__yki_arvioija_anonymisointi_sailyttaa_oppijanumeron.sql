ALTER TABLE yki_arvioija
    DROP CONSTRAINT yki_arvioija_anonymisoidulla_ei_henkilotietoja,
    ADD CONSTRAINT yki_arvioija_anonymisoidulla_ei_henkilotietoja CHECK (
        anonymisoitu IS NULL
            OR (henkilotunnus IS NULL
            AND sukunimi IS NULL
            AND etunimet IS NULL
            AND sahkopostiosoite IS NULL
            AND katuosoite IS NULL
            AND postinumero IS NULL
            AND postitoimipaikka IS NULL
            AND puhelinnumero IS NULL
            AND solki_tunnus IS NULL
            AND solki_lahetysvirhe IS NULL)
        );

COMMENT ON COLUMN yki_arvioija.anonymisoitu IS
    'Hetki, jona merkinnan henkilotiedot tyhjennettiin viimeisen arviointikauden paatyttya (sailytysaika kitu.yki.arvioijarekisteri.sailytysaika, oletuksena nolla). Oppijanumero, kaudet, kielet, tasot ja paivat sailyvat, kausien ja muutoslokin ASHA-numerot tyhjennetaan. Anonymisoitu merkinta ei nay kayttoliittymassa eika sita laheteta Solkiin. Saman henkilon uusi lisays palauttaa merkinnan ja nollaa taman leiman. Ennen V151:ta anonymisoiduilta riveilta myos oppijanumero on tyhjennetty.';
