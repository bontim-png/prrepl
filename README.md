# PRREPL

Startpunt voor de tools en datasets in deze repository. De onderdelen staan per project bij elkaar; gebruik de links hieronder in plaats van door losse bestanden te zoeken.

## Projecten

### CCI France – makelaarsprospectdatabase
- [E-mailverrijking: Python-tool, installatie en uitleg](tools/cci-email-enricher/README.md)
- [Python-script](tools/cci-email-enricher/cci_email_enricher.py)
- [Benodigde pakketten](tools/cci-email-enricher/requirements.txt)

De prospectdatabase is opgezet als één hoofdrecord per makelaarskantoor. De samengevoegde Excel-uitvoer heeft één werkblad (**Prospects**) met filters, vaste identificatiekolommen en de e-mailzoekvelden op dezelfde rij. De gegenereerde Excel-uitvoer is op dit moment als bestand in de ChatGPT-sessie beschikbaar; het binaire Excel-bestand is nog niet in deze GitHub-repository opgeslagen.

### Pro-Booking France Prospect Scan
De bestaande scanworkflow staat onder `.github/workflows/` en de scannerbestanden onder `tools/probooking-prospect-scanner/`.

## Werkwijze CCI-database
1. Zoek een kantoor op bedrijfsnaam, SIREN, postcode of gemeente met de filterpijlen in het werkblad.
2. Controleer de contactpersoon/directeur die in dezelfde rij staat.
3. Zoek eerst een gepubliceerd persoonlijk zakelijk e-mailadres.
4. Gebruik pas daarna het algemene e-mailadres van het kantoor.
5. Bewaar bij ieder gevonden adres de bron-URL en onderzoeksstatus.

Prospectbestanden en verrijkte contactgegevens worden niet automatisch in deze openbare repository geplaatst.