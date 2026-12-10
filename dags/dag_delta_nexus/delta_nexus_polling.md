# Delta Nexus polling
[**Formål**](#formål) | [**Dataflow**](#dataflow) | [**Beskrivelse**](#beskrivelse) | [**Afhængigheder**](#afhængigheder) | [**Schedule**](#schedule)

Se også [delta_nexus_processing](/dags/delta_nexus_processing/grid) ([dokumentation](delta_nexus_processing.md)), som behandler de udvalgte brugere.

## Formål

Finde ændringer i Delta for brugere med Nexus-rolle og udløse [delta_nexus_processing](/dags/delta_nexus_processing/grid), som opdaterer brugerne i Nexus og rapporterer ændringerne.

## Dataflow

Delta engagementshistorik → aktive engagementer og brugere med Nexus-rolle → registrerings-ID'er, bruger-UUID'er og gyldighedsdato via Airflow til behandlings-DAG'en.

Kun registrerings-ID'er, bruger-UUID'er og gyldighedsdato sendes til behandlings-DAG'en; personoplysninger hentes først dér. Registrerings-ID'er opbevares også i Airflows kørselsmetadata for at undgå at udløse samme registrering igen.

## Beskrivelse

**`delta_nexus_polling`** venter om nødvendigt, indtil den seneste behandlingskørsel blev startet for mindst ti minutter siden, før den søger efter ændringer. Den foretager én `from`-forespørgsel fra det tidligste af seneste vellykkede datainterval og en time før det aktuelle dataintervals slutning. Kl. 06:00, 14:00 og 22:00 lokal tid foretager den `validFrom`-forespørgsler for dagens dato og eventuelle oversete datoer siden sidste vellykkede polling. Tidsstempler er i UTC, mens gyldighedsdatoen følger `Europe/Copenhagen` (CET/CEST). Pollingen fjerner dubletter på registrerings-ID og fravælger ID'er, der allerede findes i konfigurationen for en bevaret behandlingskørsel, også hvis behandlingen fejlede. Derfor bliver en registrering ikke udløst igen af en senere `validFrom`-forespørgsel, så længe Airflows kørselsmetadata bevares. Den finder aktive Nexus-produktionsrolle-brugere (ikke Review) med ADGUID pr. aktivt engagement. Brugere uden ADGUID kan genfindes i efterfølgende pollinger, så længe registreringen indgår i søgevinduet. Hvis ingen findes, springes behandlingen over; ellers udløses én samlet `delta_nexus_processing`-kørsel med de valgte registrerings-ID'er, unikke bruger-UUID'er og gyldighedsdatoen. Pollingen venter på resultatet.

Uden en tidligere vellykket polling starter `from`-søgningen en time før dataintervallets slutning. `catchup=False` betyder, at en senere aktivering ikke automatisk gennemgår alle tidligere 15-minutters intervaller. Når der findes en tidligere vellykket kørsel, genlæses ændringer siden denne; oversete gyldighedsdatoer genlæses ved næste planlagte `validFrom`-tidspunkt. Registreringer uden Nexus-rolle kan genfindes i de efterfølgende pollinger, så længe de indgår i søgevinduet. `from`-søgningen kører hvert kvarter, også omkring midnat. Et task-retry efter fejl kan behandle en allerede påbegyndt batch igen; registrerings-ID'erne forhindrer nye udløsninger fra polling, ikke Airflows retries.

Anvend kommunens gældende processer for risikovurdering, sikker transport og opbevaring af Airflow-logs og kørselsmetadata.

## Afhængigheder

:key: | **Airflow Connections**

**Delta API:**
- **`delta_prod`**
- **Conn Type:** HTTP
- **Påkrævede felter:** Host, Login, Password og Extra med `token_url`.

API-legitimationsoplysninger opbevares i Airflow Connections, ikke i DAG-koden.

## Schedule

- **`delta_nexus_polling`:** `*/15 * * * *` (hvert 15. minut døgnet rundt i `Europe/Copenhagen`, inklusive skift mellem CET og CEST); `validFrom` forespørges kl. 06:00, 14:00 og 22:00 lokal tid med otte timers mellemrum. Gyldighedsdato følger lokal dato; `from`-tidsstempler sendes fortsat som UTC-instanter til Delta.
- Startdato 9. november 2026 kl. 00:00 i `Europe/Copenhagen`, `catchup=False` og højst én aktiv kørsel. To retries med to minutters mellemrum; udløseropgaven har dog nul retries og genstarter ikke en eksisterende behandlingskørsel. DAG'en er sat til at være pauseret ved oprettelse.
