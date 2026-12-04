import SQL from "sql-template-strings"
import { TestDB } from "./baseFixture"
import { FixturePerson, peopleFixture } from "./basePeopleFixture"

export interface YkiArviointioikeus {
  kieli: string
  tasot: Set<string>
  kaudenAlkupaiva: string
  kaudenPaattymispaiva: string | null
  ensimmainenRekisterointipaiva: string
}

const createArvioija = (
  person: FixturePerson,
  {
    ensimmainenRekisterointipaiva = "2024-09-01",
    kaudenAlkupaiva = "2024-09-01",
    kaudenPaattymispaiva = "2029-09-01",
    kieli = "FIN",
    tasot = new Set(["PT", "KT", "YT"]),
  }: Partial<YkiArviointioikeus>,
) => {
  const p = peopleFixture[person]
  return {
    arvioijaOid: p.oppijanumero,
    henkilotunnus: p.hetu,
    sukunimi: p.sukunimi,
    etunimet: p.etunimet,
    sahkopostiosoite: p.email,
    katuosoite: p.osoite.katuosoite,
    postinumero: p.osoite.postinumero,
    postitoimipaikka: p.osoite.postitoimipaikka,
    ensimmainenRekisterointipaiva,
    kaudenAlkupaiva,
    kaudenPaattymispaiva,
    kieli,
    tasot,
  }
}

export const fixtureData = {
  ranja: createArvioija("ranja", {}),
  fanni: createArvioija("fanni", {}),
  eino: createArvioija("eino", {}),
  petro: createArvioija("petro", {}),
  pernilla: createArvioija("pernilla", {}),
  kalervo: createArvioija("kalervo", {}),
  toni: createArvioija("toni", {}),
  amalia: createArvioija("amalia", {}),
  topi: createArvioija("topi", {}),
  tobias: createArvioija("tobias", {}),
  silja: createArvioija("silja", {}),
  anniina: createArvioija("anniina", {}),
  magdalena: createArvioija("magdalena", {}),
} as const

export type YkiArvioijaName = keyof typeof fixtureData

export const insert = async (db: TestDB, arvioijaName: YkiArvioijaName) => {
  const arvioija = fixtureData[arvioijaName]

  const arvioijaId = (
    await db.dbClient.query<{ id: number }>(SQL`
      INSERT INTO yki_arvioija (arvioija_oid,
                                henkilotunnus,
                                sukunimi,
                                etunimet,
                                sahkopostiosoite,
                                katuosoite,
                                postinumero,
                                postitoimipaikka,
                                arvioijan_ensimmainen_rekisterointipaiva)
      VALUES (${arvioija.arvioijaOid},
              ${arvioija.henkilotunnus},
              ${arvioija.sukunimi},
              ${arvioija.etunimet},
              ${arvioija.sahkopostiosoite},
              ${arvioija.katuosoite},
              ${arvioija.postinumero},
              ${arvioija.postitoimipaikka},
              ${arvioija.ensimmainenRekisterointipaiva})
      RETURNING id
  `)
  )[0].id

  const kausiId = (
    await db.dbClient.query(SQL`
      INSERT INTO yki_arvioija_arviointikausi (arvioija_id, alkupaiva, paattymispaiva)
      VALUES (${arvioijaId}, ${arvioija.kaudenAlkupaiva}, ${arvioija.kaudenPaattymispaiva})
      RETURNING id
  `)
  )[0].id

  await db.dbClient.query(SQL`
      INSERT INTO yki_arvioija_arviointikausi_oikeus (kausi_id, kieli, tasot)
      VALUES (${kausiId}, ${arvioija.kieli}, ${arvioija.tasot})
  `)
}
