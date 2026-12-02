import {
  CloudWatchLogsClient,
  GetQueryResultsCommand,
  ResultField,
  StartQueryCommand,
} from "@aws-sdk/client-cloudwatch-logs"
import { PublishCommand, SNSClient } from "@aws-sdk/client-sns"
import {
  GetParameterCommand,
  PutParameterCommand,
  SSMClient,
} from "@aws-sdk/client-ssm"
import {
  ChatbotNotification,
  IKKUNAN_ENIMMAISPITUUS_MS,
  Kyselyikkuna,
  kyselyikkuna,
  saapumisilmoitus,
  sahkopostiksi,
  SuoritusRyhma,
  yhteenveto,
  yhteenvetoIlmanErittelya,
} from "./summary"

interface AlarmState {
  value: "OK" | "ALARM" | "INSUFFICIENT_DATA"
  timestamp: string
}

export interface AlarmStateChangeEvent {
  "detail-type": "CloudWatch Alarm State Change"
  detail: {
    alarmName: string
    state: AlarmState
    previousState: AlarmState
  }
}

export interface ScheduledEvent {
  "detail-type": "Scheduled Event"
  time: string
}

const logs = new CloudWatchLogsClient({})
const sns = new SNSClient({})
const ssm = new SSMClient({})

const QUERY = `filter attributes.arvioitu = 1 and attributes.tallennettu = 1 and status.code != "ERROR"
| stats count(*) as lkm, min(@timestamp) as alku, max(@timestamp) as loppu
    by attributes.tutkintopaiva as tutkintopaiva, attributes.tutkintokieli as tutkintokieli,
       attributes.tutkintotaso as tutkintotaso, attributes.arviointitila as arviointitila`

const ALKUMARGINAALI_MS = 5 * 60 * 1000
// Span näkyy Logs Insightsissa vasta hetken kuluttua. Raportti päättyy siksi
// tämän verran ennen nykyhetkeä, ja loput jäävät seuraavaan raporttiin.
const SPANIEN_VIIVE_MS = 2 * 60 * 1000
const KYSELYN_AIKARAJA_MS = 90 * 1000
const UUSINNAN_VIIVE_MS = 60 * 1000

const odota = (ms: number) => new Promise((r) => setTimeout(r, ms))

const insightsAika = (arvo: string) => new Date(arvo.replace(" ", "T") + "Z")

const ryhmaksi = (rivi: ResultField[]): SuoritusRyhma => {
  const kentta = (nimi: string) =>
    rivi.find((f) => f.field === nimi)?.value || undefined
  return {
    tutkintopaiva: kentta("tutkintopaiva"),
    tutkintokieli: kentta("tutkintokieli"),
    tutkintotaso: kentta("tutkintotaso"),
    arviointitila: kentta("arviointitila"),
    lkm: Number(kentta("lkm") ?? 0),
    alku: insightsAika(kentta("alku")!),
    loppu: insightsAika(kentta("loppu")!),
  }
}

const haeRyhmat = async ({ alku, loppu }: Kyselyikkuna) => {
  const { queryId } = await logs.send(
    new StartQueryCommand({
      logGroupName: process.env.LOG_GROUP,
      startTime: alku.getTime() / 1000,
      endTime: loppu.getTime() / 1000,
      queryString: QUERY,
    }),
  )
  const takaraja = Date.now() + KYSELYN_AIKARAJA_MS
  while (Date.now() < takaraja) {
    await odota(2000)
    const tulos = await logs.send(new GetQueryResultsCommand({ queryId }))
    if (tulos.status === "Complete") {
      return (tulos.results ?? []).map(ryhmaksi)
    }
    if (tulos.status !== "Running" && tulos.status !== "Scheduled") {
      throw new Error(`Insights-kysely päättyi tilaan ${tulos.status}`)
    }
  }
  throw new Error("Insights-kysely ei valmistunut ajoissa")
}

const haeRaportoituAsti = async () => {
  const { Parameter } = await ssm.send(
    new GetParameterCommand({ Name: process.env.RAPORTOITU_ASTI_PARAMETRI }),
  )
  const aika = new Date(Parameter?.Value ?? "")
  return isNaN(aika.getTime()) ? undefined : aika
}

const tallennaRaportoituAsti = (aika: Date) =>
  ssm.send(
    new PutParameterCommand({
      Name: process.env.RAPORTOITU_ASTI_PARAMETRI,
      Value: aika.toISOString(),
      Overwrite: true,
    }),
  )

const julkaise = (viesti: ChatbotNotification) =>
  sns.send(
    new PublishCommand({
      TopicArn: process.env.TOPIC_ARN,
      Message: JSON.stringify(viesti),
    }),
  )

const julkaiseSahkopostina = async (viesti: ChatbotNotification) => {
  if (!process.env.EMAIL_TOPIC_ARN) return
  const { otsikko, teksti } = sahkopostiksi(viesti)
  await sns.send(
    new PublishCommand({
      TopicArn: process.env.EMAIL_TOPIC_ARN,
      Subject: otsikko,
      Message: teksti,
    }),
  )
}

const julkaiseYhteenveto = (viesti: ChatbotNotification) =>
  Promise.all([
    julkaise(viesti),
    julkaiseSahkopostina(viesti).catch((e) =>
      console.error("Yhteenvedon lähetys sähköpostiin epäonnistui", e),
    ),
  ])

const haeUudelleenYrittaen = async (ikkuna: Kyselyikkuna) => {
  const hae = () =>
    haeRyhmat(ikkuna).catch((e) => {
      console.error("YKI-suoritusten erittelyn haku epäonnistui", e)
      return undefined
    })
  const ryhmat = await hae()
  if (ryhmat && ryhmat.length > 0) return ryhmat
  await odota(UUSINNAN_VIIVE_MS)
  return hae()
}

const eraPaattyi = async (halytysAlkoi: Date, halytysPaattyi: Date) => {
  const ikkuna = kyselyikkuna(
    await haeRaportoituAsti(),
    new Date(halytysPaattyi.getTime() - SPANIEN_VIIVE_MS),
    new Date(halytysAlkoi.getTime() - ALKUMARGINAALI_MS),
  )
  const ryhmat = ikkuna && (await haeUudelleenYrittaen(ikkuna))
  await julkaiseYhteenveto(
    ryhmat && ryhmat.length > 0
      ? yhteenveto(ryhmat)
      : yhteenvetoIlmanErittelya(halytysAlkoi, halytysPaattyi),
  )
  if (ikkuna && ryhmat) {
    await tallennaRaportoituAsti(ikkuna.loppu)
  }
}

const paivakooste = async (nyt: Date) => {
  const loppu = new Date(nyt.getTime() - SPANIEN_VIIVE_MS)
  const ikkuna = kyselyikkuna(
    await haeRaportoituAsti(),
    loppu,
    new Date(loppu.getTime() - IKKUNAN_ENIMMAISPITUUS_MS),
  )
  if (!ikkuna) return
  const ryhmat = await haeRyhmat(ikkuna)
  if (ryhmat.length > 0) {
    await julkaiseYhteenveto(yhteenveto(ryhmat))
  }
  await tallennaRaportoituAsti(ikkuna.loppu)
}

export const handler = async (
  event: AlarmStateChangeEvent | ScheduledEvent,
) => {
  if (event["detail-type"] === "Scheduled Event") {
    await paivakooste(new Date(event.time))
    return
  }

  const { state, previousState } = event.detail

  if (state.value === "ALARM") {
    await julkaise(saapumisilmoitus())
    return
  }

  if (state.value === "OK" && previousState.value === "ALARM") {
    await eraPaattyi(
      new Date(previousState.timestamp),
      new Date(state.timestamp),
    )
  }
}
