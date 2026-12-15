ALTER TABLE yki_arvioija
    ADD COLUMN anonymisoitu TIMESTAMPTZ,
    ALTER COLUMN arvioija_oid DROP NOT NULL,
    ALTER COLUMN sukunimi DROP NOT NULL,
    ALTER COLUMN etunimet DROP NOT NULL,
    ALTER COLUMN katuosoite DROP NOT NULL,
    ALTER COLUMN postinumero DROP NOT NULL,
    ALTER COLUMN postitoimipaikka DROP NOT NULL,
    ADD CONSTRAINT yki_arvioija_henkilotiedot_pakollisia_ellei_anonymisoitu CHECK (
        anonymisoitu IS NOT NULL
            OR (arvioija_oid IS NOT NULL
            AND sukunimi IS NOT NULL
            AND etunimet IS NOT NULL
            AND katuosoite IS NOT NULL
            AND postinumero IS NOT NULL
            AND postitoimipaikka IS NOT NULL)
        ),
    ADD CONSTRAINT yki_arvioija_anonymisoidulla_ei_henkilotietoja CHECK (
        anonymisoitu IS NULL
            OR (arvioija_oid IS NULL
            AND henkilotunnus IS NULL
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
    'Hetki, jona merkinnan henkilotiedot tyhjennettiin sailytysajan (kitu.yki.arvioijarekisteri.sailytysaika) umpeuduttua viimeisen arviointikauden paattymisesta. Kaudet, kielet, tasot ja paivat sailyvat tilastointia varten, kausien ja muutoslokin ASHA-numerot tyhjennetaan. Anonymisoitu merkinta ei nay kayttoliittymassa eika sita laheteta Solkiin.';

COMMENT ON TABLE yki_arvioija_poisto IS
    'Solkiin lahetettavien poistoilmoitusten jono. Rivi syntyy, kun arvioija anonymisoidaan sailytysajan umpeuduttua, ja poistuu, kun Solki on vastaanottanut ilmoituksen.';
