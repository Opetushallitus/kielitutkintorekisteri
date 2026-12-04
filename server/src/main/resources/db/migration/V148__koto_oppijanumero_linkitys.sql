CREATE TABLE koto_oppijanumero_linkitys
(
    oppijanumero henkilo_oid PRIMARY KEY,
    master_oid   henkilo_oid NOT NULL,
    CHECK (oppijanumero <> master_oid)
);
