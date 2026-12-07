# Roadmap – Neutral Compute Pipeline

## Version 0.1.2 – umgesetzt

- eigenständiger Hintergrunddienst ohne Domänenwissen
- je ein persistenter Prozess pro konfigurierter GPU
- Windows Named Pipe und POSIX-Testtransport
- Shared-Memory-Ein- und Ausgaben
- vollständige Ein-/Ausgangsprüfsummen
- faire Auftraggeber-Warteschlange
- begrenzte Queue und begrenzte Auftragsgröße
- gezielte oder automatische Worker-Wahl
- Worker-Telemetrie und kontrollierter Neustart
- expliziter lokaler CPU-Fallback, niemals stillschweigend
- Windows-Start, Stopp, Status, Selbsttest und optionaler Autostart

### Bedienkorrektur 0.1.1

- `PIPELINE_STATUS.bat` bleibt nach Erfolg und Fehler sichtbar geöffnet.
- Ein fehlender festgelegter Python-Interpreter wird direkt angezeigt.
- OFFLINE-Zustand, Exit-Code und Log-Hinweis gehen nicht mehr durch ein sofort schließendes Fenster verloren.

### Bedienkorrektur 0.1.2

- `PIPELINE_SELF_TEST.bat` bleibt nach Erfolg und Fehler sichtbar geöffnet.
- Der feste Python-Interpreter wird vor dem Test geprüft.
- Exit-Code und relevante Worker-Logs bleiben bei Fehlschlag sichtbar.

## Nächster sinnvoller Schritt nach Hardwareabnahme

Erst reale Messungen auf den zwei RTX 6000 entscheiden über weitere Optimierung. Kandidaten sind ausschließlich:

- Transferbündelung für wiederholte gleichförmige Aufträge
- resident gekennzeichnete, rekonstruierbare Arbeitsblöcke
- größenabhängige CPU/GPU-Schwellen
- feinere Telemetrie für H2D-, Kernel- und D2H-Zeit

Keine dieser Erweiterungen ist in 0.1.2 vorgetäuscht.
