# behovsakkumulator

![Bygg og deploy](https://github.com/navikt/helse-behovsakkumulator/workflows/Bygg%20og%20deploy/badge.svg)

Setter sammen svarene på et behov til ett komplett svar.

## Hva appen gjør

Et behov på rapiden kan be om flere ting samtidig, og hver del besvares av en egen app, for eksempel en av Sparkel-appene. Behovsakkumulator samler delsvarene. Når alle delene i behovet har fått et svar, publiserer den ett samlet svar der behovet er markert som ferdig. Appen som sendte behovet, lytter bare på det ferdige svaret. Dette gjelder også behov med bare én del.

Delsvarene lagres midlertidig i Valkey. Mangler det fortsatt svar etter 30 minutter, gir appen opp behovet og sender en melding om at det ikke ble besvart fullstendig.

## Integrasjoner

- **Mottar** delsvar på behov fra rapiden, sendt av appene som løser behovene.
- **Sender** det samlede svaret på rapiden, til appen som sendte behovet, for eksempel Spleis eller Spesialist.
- **Sender** `behov_uten_fullstendig_løsning` på rapiden når et behov ikke er besvart innen 30 minutter. Spetakkel overvåker disse.

## Henvendelser

Spørsmål om koden kan stilles som issues her på GitHub.

### For Nav-ansatte

Interne henvendelser kan sendes via Slack i kanalen [#helseytelser](https://nav-it.slack.com/archives/CD1KVMPJ6).
