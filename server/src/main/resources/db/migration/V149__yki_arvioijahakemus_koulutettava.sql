CREATE TABLE yki_arvioijahakemus_koulutettava
(
    hakemus_oid   TEXT PRIMARY KEY,
    arvioija_oid  TEXT        NOT NULL,
    tiiviste      TEXT,
    lahetetty     TIMESTAMPTZ,
    lahetysyritys TIMESTAMPTZ NOT NULL,
    lahetysvirhe  TEXT
);

COMMENT ON TABLE yki_arvioijahakemus_koulutettava IS
    'Kirjanpito Solkiin koulutettavina lahetetyista arvioijahakijoista: atarussa kasittelyssa olevat hakemukset, joiden kielitaitovaatimus tayttyy. tiiviste = viimeksi onnistuneesti lahetetyn sanoman sisallon SHA-256, jolla muuttumaton hakemus jatetaan lahettamatta uudelleen; lahetysvirhe = viimeisimman epaonnistuneen yrityksen virhe, tyhja onnistumisen jalkeen. Nimia, yhteystietoja tai hakemuksen vastauksia ei talleteta. Sailytys: rivi poistetaan, kun hakemus ei enaa ole atarun kasittelyssa olevien listauksessa (tyhja listaus ei poista mitaan).';
