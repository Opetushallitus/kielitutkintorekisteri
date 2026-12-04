#!/usr/bin/env bash
#
# Tarkistaa asennettujen npm-pakettien rekisteriallekirjoitukset ja
# alkuperätodistukset (`npm audit signatures`) annetussa hakemistossa.
#
# npm-rekisterin attestations-rajapinta vastaa ajoittain yksittäisen paketin
# kohdalla rungolla, joka ei ole JSONia (FETCH_ERROR). Vika on rekisterin
# päässä ja kestää tunteja, joten uusi yritys samalta ajurilta ei yleensä auta.
# Jos jokainen yritys kaatuu juuri tähän, tarkistus päättyy varoitukseen eikä
# virheeseen: allekirjoituksia ei silloin ole tarkistettu, mutta `npm ci` on
# verrannut jokaisen paketin lockin tiivisteeseen. Kaikki muut virheet, myös
# virheellinen allekirjoitus, kaatavat tarkistuksen.
#
# Käyttö: scripts/verify-npm-signatures.sh <hakemisto>

set -euo pipefail

source "$( dirname "${BASH_SOURCE[0]}" )/common-functions.sh"

if [ $# -ne 1 ]; then
  echo "Käyttö: $0 <hakemisto>" >&2
  exit 2
fi

cd "$REPO_ROOT/$1"

ATTEMPTS="${NPM_SIGNATURES_ATTEMPTS:-3}"
DELAY_SECONDS="${NPM_SIGNATURES_DELAY_SECONDS:-20}"
ATTESTATIONS_URL="https://registry.npmjs.org/-/npm/v1/attestations/"

output="$(mktemp)"
trap 'rm -f "$output"' EXIT

function rekisteri_vastasi_virheellisesti {
  grep -q "npm error code FETCH_ERROR" "$output" \
    && grep -q "invalid json response body at ${ATTESTATIONS_URL}" "$output"
}

for attempt in $(seq 1 "$ATTEMPTS"); do
  if npm audit signatures 2>&1 | tee "$output"; then
    exit 0
  fi
  if ! rekisteri_vastasi_virheellisesti; then
    echo "::error::npm audit signatures epäonnistui."
    exit 1
  fi
  if [ "$attempt" -lt "$ATTEMPTS" ]; then
    echo "::warning::npm-rekisterin attestations-rajapinta vastasi virheellisesti (yritys $attempt/$ATTEMPTS), uusi yritys $DELAY_SECONDS s kuluttua."
    sleep "$DELAY_SECONDS"
  fi
done

paketti="$(grep -o "${ATTESTATIONS_URL}[^ ]*" "$output" | head -1 | sed "s#${ATTESTATIONS_URL}##")"
echo "::warning::npm-pakettien allekirjoituksia ei voitu tarkistaa hakemistossa $1: npm-rekisterin attestations-rajapinta vastasi virheellisesti $ATTEMPTS kertaa (${paketti:-tuntematon paketti})."
exit 0
