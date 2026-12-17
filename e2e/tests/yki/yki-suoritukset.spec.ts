import { beforeEach, describe, expect, test } from "../../fixtures/baseFixture"
import SQL from "sql-template-strings"
import { peopleFixture } from "../../fixtures/basePeopleFixture"
import { enumerate } from "../../util/arrays"

describe('"YKI Suoritukset" -page', () => {
  beforeEach(async ({ db, oauth, basePage, ykiSuoritus }) => {
    await db.withEmptyDatabase()
    await ykiSuoritus.insert(oauth, "ranja")
    await ykiSuoritus.insert(oauth, "ranjaTarkistus")
    await ykiSuoritus.insert(oauth, "petro")
    await ykiSuoritus.insert(oauth, "magdalena")

    await basePage.login()
  })

  test("yki suoritukset page is navigable from index page", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await indexPage.getYkiSuorituksetLink().click()

    await ykiSuorituksetPage.expectContentToBeVisible()
  })

  test("yki suoritukset page is navigable from main nav", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()

    await ykiSuorituksetPage.expectContentToBeVisible()
  })

  test("yki suoritus versions are hidden by default", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()

    const suoritukset = ykiSuorituksetPage.getSuoritusRow()

    await expect(suoritukset).toHaveCount(3)
  })

  test("yki suoritukset with show version history shows all suoritukset", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()

    let dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.setVersionHistory(true)
    await dialog.submit()

    const suoritukset = ykiSuorituksetPage.getSuoritusRow()

    await expect(suoritukset).toHaveCount(4)
  })

  test("tutkintokieli filter accepts several languages and the selection survives the tilastot page", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    let dialog = await ykiSuorituksetPage.openFilterDialog()
    await expect(dialog.tutkintokieli().summary).toHaveText("Kaikki")
    await dialog.setTutkintokieli(["DEU", "SWE"])
    await expect(dialog.tutkintokieli().summary).toHaveText("saksa, ruotsi")
    await dialog.submit()

    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(1)
    await expect(ykiSuorituksetPage.getPageContent()).toContainText(
      "Tutkintokieli: saksa, ruotsi",
    )

    const tilastot = await ykiSuorituksetPage.openTilastot()
    await expect(tilastot.getPageContent()).toContainText(
      "Tutkintokieli: saksa, ruotsi",
    )
    await expect(tilastot.getYhteensa()).toHaveText("1")

    await tilastot.backToSuoritukset()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(1)

    dialog = await ykiSuorituksetPage.openFilterDialog()
    await expect(dialog.tutkintokieli().summary).toHaveText("saksa, ruotsi")
    await dialog.setTutkintokieli([])
    await expect(dialog.tutkintokieli().summary).toHaveText("Kaikki")
    await dialog.submit()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(3)
  })

  test("filter dropdowns are block-level, because Safari cuts off the options of an inline one", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await expect(dialog.tutkintokieli().details).toHaveCSS("display", "block")
  })

  test("tilastot page keeps the active filters of the list view", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.setTutkintokieli(["FIN"])
    await dialog.submit()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(2)

    const tilastot = await ykiSuorituksetPage.openTilastot()
    await expect(tilastot.getPageContent()).toContainText(
      "Tutkintokieli: suomi",
    )
    await expect(tilastot.getSuoritusRow()).toHaveCount(2)
    await expect(tilastot.getYhteensa()).toHaveText("2")

    await tilastot.backToSuoritukset()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(2)
  })

  test("tilastot table is sortable by every column", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    const tilastot = await ykiSuorituksetPage.openTilastot()
    await expect(tilastot.getSuoritusRow()).toHaveCount(3)

    const ensimmainenSolu = (sarake: number) =>
      tilastot.getSuoritusColumn(0, sarake)

    await expect(ensimmainenSolu(0)).toHaveText("12.1.2025")

    await tilastot.sortBy("Tutkintopäivä")
    await expect(ensimmainenSolu(0)).toHaveText("25.8.2024")

    await tilastot.sortBy("Tutkintokieli")
    await expect(ensimmainenSolu(1)).toHaveText("ruotsi")
    await tilastot.sortBy("Tutkintokieli")
    await expect(ensimmainenSolu(1)).toHaveText("suomi")

    await tilastot.sortBy("Tutkintotaso")
    await expect(ensimmainenSolu(2)).toHaveText("Ylin taso")

    await tilastot.sortBy("Arviointitila")
    await expect(ensimmainenSolu(3)).toHaveText("Tarkistusarviointi tehty")

    await tilastot.sortBy("Lukumäärä")
    await expect(ensimmainenSolu(4)).toHaveText("1")
  })

  test("tilastot grouping can be configured and is kept across filtering and navigation", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    let tilastot = await ykiSuorituksetPage.openTilastot()

    await tilastot.setRyhmittely("Ei", ["tutkintokieli"])
    await expect(tilastot.getColumnHeaders()).toHaveText([
      /^Tutkintokieli/,
      /^Lukumäärä/,
    ])
    await expect(tilastot.getSuoritusRow()).toHaveCount(2)
    await expect(tilastot.getSuoritusColumn(0, 0)).toHaveText("ruotsi")
    await expect(tilastot.getSuoritusColumn(0, 1)).toHaveText("1")
    await expect(tilastot.getSuoritusColumn(1, 0)).toHaveText("suomi")
    await expect(tilastot.getSuoritusColumn(1, 1)).toHaveText("2")

    const dialog = await tilastot.openFilterDialog()
    await dialog.setTutkintokieli(["SWE"])
    await dialog.submit()
    await expect(tilastot.getColumnHeaders()).toHaveCount(2)
    await expect(tilastot.getSuoritusRow()).toHaveCount(1)

    await tilastot.backToSuoritukset()
    tilastot = await ykiSuorituksetPage.openTilastot()
    await expect(tilastot.getColumnHeaders()).toHaveCount(2)
    await expect(tilastot.getSuoritusRow()).toHaveCount(1)
  })

  test("tilastot can be grouped by tutkintovuosi only", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    const tilastot = await ykiSuorituksetPage.openTilastot()

    await tilastot.setRyhmittely("Tutkintovuosi", [])
    await expect(tilastot.getColumnHeaders()).toHaveText([
      /^Tutkintovuosi/,
      /^Lukumäärä/,
    ])
    await expect(tilastot.getSuoritusRow()).toHaveCount(2)
    await expect(tilastot.getSuoritusColumn(0, 0)).toHaveText("2025")
    await expect(tilastot.getSuoritusColumn(1, 0)).toHaveText("2024")
  })

  test("tilastot can be grouped and filtered by suoritustulos", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    const tilastot = await ykiSuorituksetPage.openTilastot()

    await tilastot.setRyhmittely("Ei", ["suoritustulos"])
    await expect(tilastot.getColumnHeaders()).toHaveText([
      /^Suoritustulos/,
      /^Lukumäärä/,
    ])
    await expect(tilastot.getSuoritusRow()).toHaveCount(3)
    await expect(tilastot.getSuoritusColumn(0, 0)).toHaveText("Suoritettu")
    await expect(tilastot.getSuoritusColumn(1, 0)).toHaveText("Hylätty")
    await expect(tilastot.getSuoritusColumn(2, 0)).toHaveText("Vilppi")

    const dialog = await tilastot.openFilterDialog()
    await dialog.setSuoritustulos(["VILPPI"])
    await dialog.submit()
    await expect(tilastot.getPageContent()).toContainText(
      "Suoritustulos: Vilppi",
    )
    await expect(tilastot.getSuoritusRow()).toHaveCount(1)
    await expect(tilastot.getSuoritusColumn(0, 1)).toHaveText("1")
  })

  test("tilastot can be downloaded as CSV", async ({ ykiSuorituksetPage }) => {
    await ykiSuorituksetPage.open()
    const tilastot = await ykiSuorituksetPage.openTilastot()

    const csv = await tilastot.downloadCSV()
    const rivit = csv
      .replace(/^\uFEFF/, "")
      .split("\n")
      .filter((rivi) => rivi.trim() !== "")

    expect(rivit[0]).toBe(
      "Tutkintopäivä;Tutkintokieli;Tutkintotaso;Arviointitila;Lukumäärä",
    )
    expect(rivit).toHaveLength(4)
  })

  test("rekisteriintuontiaika filter excludes suoritukset received outside the range", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()

    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.setTuontiaika("2020-01-01", "2020-12-31")
    await dialog.submit()

    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(0)
    await expect(ykiSuorituksetPage.getPageContent()).toContainText(
      "Rekisteriintuontiaika: 1.1.2020-31.12.2020",
    )
    const tilastot = await ykiSuorituksetPage.openTilastot()
    await expect(tilastot.getPageContent()).toContainText(
      "Rekisteriintuontiaika: 1.1.2020-31.12.2020",
    )
    await expect(tilastot.getPageContent()).toContainText(
      "Ei suorituksia valituilla rajauksilla",
    )
  })

  test("earliest tutkintopäivä covers the whole register regardless of filters", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()

    const varhaisin = ykiSuorituksetPage
      .getPageContent()
      .getByTestId("varhaisin-paiva")
    await expect(varhaisin).toHaveText(
      "Rekisterin varhaisin tutkintopäivä: 25.8.2024",
    )

    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.setTuontiaika("2020-01-01", "2020-12-31")
    await dialog.submit()

    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(0)
    await expect(varhaisin).toHaveText(
      "Rekisterin varhaisin tutkintopäivä: 25.8.2024",
    )

    const tilastot = await ykiSuorituksetPage.openTilastot()
    await expect(tilastot.getPageContent()).toContainText(
      "Ei suorituksia valituilla rajauksilla",
    )
    await expect(
      tilastot.getPageContent().getByTestId("varhaisin-paiva"),
    ).toHaveText("Rekisterin varhaisin tutkintopäivä: 25.8.2024")
  })

  test("filter dialog can be cancelled without applying the filter", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()

    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await expect(dialog.modal).toBeVisible()
    await dialog.setVersionHistory(true)
    await dialog.cancel()

    // Peruutus sulkee dialogin eikä rajaa listaa: versiohistoria jää pois.
    await expect(dialog.modal).toBeHidden()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(3)
  })

  test("yki suoritukset search", async ({ indexPage, ykiSuorituksetPage }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()
    await ykiSuorituksetPage.setSearchTerm("ranja")
    await ykiSuorituksetPage.filterSuoritukset()

    const suoritukset = ykiSuorituksetPage.getSuoritusRow()

    await expect(suoritukset).toHaveCount(1)
  })

  test("reset button clears the search and the filters", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()

    const reset = ykiSuorituksetPage
      .getPageContent()
      .getByTestId("poista-rajaukset")
    await expect(reset).toBeHidden()

    await ykiSuorituksetPage.setSearchTerm("ranja")
    await ykiSuorituksetPage.filterSuoritukset()
    await expect(reset).toBeVisible()

    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.setVersionHistory(true)
    await dialog.submit()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(2)

    await reset.click()

    await expect(reset).toBeHidden()
    await expect(ykiSuorituksetPage.getSuoritusRow()).toHaveCount(3)
  })

  test("yki suoritukset search with version history", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await ykiSuorituksetPage.openFromNavigation()
    await ykiSuorituksetPage.setSearchTerm("ranja")
    await ykiSuorituksetPage.filterSuoritukset()

    let dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.setVersionHistory(true)
    await dialog.submit()

    const suoritukset = ykiSuorituksetPage.getSuoritusRow()

    await expect(suoritukset).toHaveCount(2)
  })

  test("henkilötunnus column is hidden and arviointitila is shown in the list", async ({
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()

    const table = ykiSuorituksetPage.getSuorituksetTable()
    await expect(
      table.getByRole("columnheader", { name: "Henkilötunnus" }),
    ).toHaveCount(0)
    await expect(
      table.getByRole("columnheader", { name: "Arviointitila" }),
    ).toBeVisible()
  })

  test("should download yki suoritukset CSV and verify its content", async ({
    page,
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()

    const csvContent = await ykiSuorituksetPage.downloadCSV()
    expect(csvContent).toContain(
      [
        "Oppijanumero",
        "Sukunimi",
        "Etunimi",
        "Sukupuoli",
        "Henkilötunnus",
        "Kansalaisuus",
        "Osoite",
        "Sähköposti",
        "Tutkintopäivä",
        "Tutkintokieli",
        "Tutkintotaso",
        "Järjestäjän OID",
        "Järjestäjän nimi",
        "Arviointitila",
        "Arviointipäivä",
        "Rekisteriintuontiaika",
        "Tekstin ymmärtäminen",
        "Kirjoittaminen",
        "Puheen ymmärtäminen",
        "Puhuminen",
        "Rakenteet ja sanasto",
        "Yleisarvosana",
        "Todistuskieli",
        "Tarkistusarvioinnin saapumispäivä",
        "Tarkistusarvioinnin käsittelypäivä",
        "Tarkistusarviointi hyväksytty",
        "Asiatunnus",
        "Tarkistusarvioidut osakokeet",
        "Osakokeet joiden arvosana muuttui",
        "Perustelu",
        "Tila lähetetty",
        "Opiskeluoikeus-OID",
        "Solki-tunniste",
        "Suoritustulos",
      ].join(";") + "\n",
    )
  })

  test("CSV täydentää puuttuvan henkilötunnuksen oppijanumerorekisteristä vain valittaessa", async ({
    db,
    page,
    ykiSuorituksetPage,
  }) => {
    const onrHetu = "010180U943H"
    const tallennettuHetu = peopleFixture.petro.hetu
    await db.dbClient.query(
      SQL`UPDATE yki_suoritus SET hetu = NULL WHERE suorittajan_oid = ${peopleFixture.ranja.oppijanumero}`,
    )
    await ykiSuorituksetPage.open()

    const ilmanTaydennysta = await ykiSuorituksetPage.downloadCSV()
    expect(ilmanTaydennysta).not.toContain(onrHetu)
    expect(ilmanTaydennysta).toContain(tallennettuHetu)

    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.fillMissingHetut(true)
    await dialog.submit()
    await expect(
      page.getByText("Puuttuvat henkilötunnukset täydennetään CSV-tiedostoon"),
    ).toBeVisible()

    const taydennettyna = await ykiSuorituksetPage.downloadCSV()
    expect(taydennettyna).toContain(onrHetu)
    expect(taydennettyna).toContain(tallennettuHetu)
  })

  test("should download yki suoritukset without henkilötiedot CSV and verify its content", async ({
    page,
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()

    const dialog = await ykiSuorituksetPage.openFilterDialog()
    await dialog.hideHenkilotiedot(true)
    await dialog.submit()

    const csvContent = await ykiSuorituksetPage.downloadCSV()

    expect(csvContent).toContain(
      [
        "Sukupuoli",
        "Kansalaisuus",
        "Tutkintopäivä",
        "Tutkintokieli",
        "Tutkintotaso",
        "Järjestäjän OID",
        "Järjestäjän nimi",
        "Arviointitila",
        "Arviointipäivä",
        "Rekisteriintuontiaika",
        "Tekstin ymmärtäminen",
        "Kirjoittaminen",
        "Puheen ymmärtäminen",
        "Puhuminen",
        "Rakenteet ja sanasto",
        "Yleisarvosana",
        "Todistuskieli",
        "Tarkistusarvioinnin saapumispäivä",
        "Tarkistusarvioinnin käsittelypäivä",
        "Tarkistusarviointi hyväksytty",
        "Asiatunnus",
        "Tarkistusarvioidut osakokeet",
        "Osakokeet joiden arvosana muuttui",
        "Perustelu",
        "Tila lähetetty",
        "Suoritustulos",
      ].join(";"),
    )
  })

  describe("Version history columns", () => {
    test("Solki-tunniste and Versio columns are not shown by default", async ({
      ykiSuorituksetPage,
    }) => {
      await ykiSuorituksetPage.open()

      const table = ykiSuorituksetPage.getSuorituksetTable()
      await expect(
        table.getByRole("columnheader", { name: "Solki-tunniste" }),
      ).toHaveCount(0)
      await expect(
        table.getByRole("columnheader", { name: "Versio" }),
      ).toHaveCount(0)
    })

    test("Solki-tunniste and Versio columns are shown when versionHistory is enabled", async ({
      ykiSuorituksetPage,
    }) => {
      await ykiSuorituksetPage.open()

      const dialog = await ykiSuorituksetPage.openFilterDialog()
      await dialog.setVersionHistory(true)
      await dialog.submit()

      const table = ykiSuorituksetPage.getSuorituksetTable()
      await expect(
        table.getByRole("columnheader", { name: "Solki-tunniste" }),
      ).toBeVisible()
      await expect(
        table.getByRole("columnheader", { name: "Versio" }),
      ).toBeVisible()
    })
  })

  describe("Sorting", () => {
    const sortTestCases = [
      {
        column: "Oppijanumero",
        tableColumnIndex: 1,
        order: [
          "1.2.246.562.24.59267607404",
          "1.2.246.562.24.33342764709",
          "1.2.246.562.24.20281155246",
        ],
      },
      {
        column: "Sukunimi",
        tableColumnIndex: 2,
        order: ["Öhman-Testi", "Sallinen-Testi", "Kivinen-Testi"],
      },
      {
        column: "Etunimi",
        tableColumnIndex: 3,
        order: ["Ranja Testi", "Petro Testi", "Magdalena Testi"],
      },
      {
        column: "Tutkintopäivä",
        tableColumnIndex: 4,
        order: ["25.8.2024", "1.9.2024", "12.1.2025"],
      },
      {
        column: "Tutkintokieli",
        tableColumnIndex: 5,
        order: ["SWE", "FIN", "FIN"],
      },
      {
        column: "Tutkintotaso",
        tableColumnIndex: 6,
        order: ["YT", "YT", "PT"],
      },
    ] as const

    for (const testCase of sortTestCases) {
      const { column, tableColumnIndex, order } = testCase
      const reverseOrder = [...order].reverse()

      test(`registry data can be sorted by "${column}"`, async ({
        ykiSuorituksetPage: page,
      }) => {
        await page.open()

        const sortByLink = page.getTableColumnHeaderLink(column)
        await sortByLink.click()

        for (const [expected, row] of enumerate(order)) {
          const actualValue = page.getSuoritusColumn(row, tableColumnIndex)
          await expect(actualValue).toHaveText(expected)
        }

        await sortByLink.click()

        for (const [expected, row] of enumerate(reverseOrder)) {
          const actualValue = page.getSuoritusColumn(row, tableColumnIndex)
          await expect(actualValue).toHaveText(expected)
        }
      })
    }
  })

  describe("Sorting with version history", () => {
    const solkiColumnIndex = 9

    // With version history enabled, 4 rows are shown.
    // Solki IDs: petro=123123, magdalena=172836, ranja=183424, ranjaTarkistus=183424
    const solkiSortTestCase = {
      column: "Solki-tunniste",
      tableColumnIndex: solkiColumnIndex,
      // First click inherits current direction (DESC)
      order: ["183424", "183424", "172836", "123123"],
    } as const

    test(`registry data can be sorted by "Solki-tunniste"`, async ({
      ykiSuorituksetPage: page,
    }) => {
      await page.open()

      const dialog = await page.openFilterDialog()
      await dialog.setVersionHistory(true)
      await dialog.submit()

      const { column, tableColumnIndex, order } = solkiSortTestCase
      const reverseOrder = [...order].reverse()

      const sortByLink = page.getTableColumnHeaderLink(column)
      await sortByLink.click()

      for (const [expected, row] of enumerate(order)) {
        const actualValue = page.getSuoritusColumn(row, tableColumnIndex)
        await expect(actualValue).toHaveText(expected)
      }

      await sortByLink.click()

      for (const [expected, row] of enumerate(reverseOrder)) {
        const actualValue = page.getSuoritusColumn(row, tableColumnIndex)
        await expect(actualValue).toHaveText(expected)
      }
    })

    test(`registry data can be sorted by "Versio"`, async ({
      ykiSuorituksetPage: page,
    }) => {
      await page.open()

      const dialog = await page.openFilterDialog()
      await dialog.setVersionHistory(true)
      await dialog.submit()

      // Verify Versio column is sortable by checking the sort link exists and
      // that sorting changes the row order. Fixtures are inserted in order:
      // ranja, ranjaTarkistus, petro, magdalena — so lastModified increases
      // in that order. Verify via the Solki-tunniste column (index 9).
      const sortByLink = page.getTableColumnHeaderLink("Versio")
      await sortByLink.click()

      // First click: DESC (newest first) — magdalena(172836), petro(123123), then ranja pair(183424)
      await expect(page.getSuoritusColumn(0, solkiColumnIndex)).toHaveText(
        "172836",
      )
      await expect(page.getSuoritusColumn(1, solkiColumnIndex)).toHaveText(
        "123123",
      )

      await sortByLink.click()

      // Second click: ASC (oldest first) — ranja pair(183424), then petro(123123), magdalena(172836)
      await expect(page.getSuoritusColumn(2, solkiColumnIndex)).toHaveText(
        "123123",
      )
      await expect(page.getSuoritusColumn(3, solkiColumnIndex)).toHaveText(
        "172836",
      )
    })
  })
})
