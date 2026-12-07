# Release Acceptance – Neutral Compute Pipeline 0.1.2

## Ergebnis

Der Stand ist als eigenständige, domänenneutrale Hintergrundpipeline freigegeben. Es wurde kein Code aus dem untersuchten Maestro-Paket übernommen. Verwendet wurden nur abstrakte Prinzipien wie persistente Worker, lokale Prozesskommunikation und Shared Memory.

## Verifizierte Verträge

- Der Coordinator importiert oder initialisiert kein PyTorch/CUDA.
- Jeder konfigurierte CUDA-Worker ist ein eigener langlebiger Prozess und besitzt genau ein Gerät.
- Array-Daten laufen über Shared Memory; die Pipe überträgt nur JSON-Metadaten.
- Ein- und Ausgaben werden vollständig mit BLAKE2b-128 geprüft.
- Der Server validiert Operation, Form, Datentyp und Ausgabevertrag unabhängig vom Client.
- Es kann kein beliebiger Python-Code an Worker gesendet werden.
- Die Scheduler-Queue verteilt Auftraggeber fair und besitzt feste globale und workerbezogene Grenzen.
- Ein abgelaufener, noch nicht gestarteter Auftrag wird nicht später unbemerkt ausgeführt.
- Ein hart beendeter Worker erhält beim Neustart neue eigene Job- und Ergebniskanäle; die übrigen Worker bleiben unberührt.
- Ein Worker-Neustart wurde durch echtes Prozesssignal geprüft; anschließend wurde erfolgreich weitergerechnet.
- Shutdown beendet Listener, Coordinator und Worker kontrolliert.
- CPU-Fallback ist ausschließlich über die ausdrücklich benannte Client-Methode möglich und niemals stillschweigend.

## Automatisierte Abnahme

- Pytest: **8/8 bestanden**
- Python-3.10-Grammatikprüfung: **27/27 Python-Dateien bestanden**
- JSON-Parsing: vollständig bestanden
- Client-Import ohne Torch-Initialisierung: bestanden
- IPC-/Shared-Memory-End-to-End: bestanden
- parallele Auftraggeber: bestanden
- alle 9 Operationen: bestanden
- Worker-Kill → Neustart → erneute Berechnung: bestanden
- fehlende CUDA-Hardware wird als eindeutiger Worker-Fehler sichtbar und führt nicht zu einem Hänger

## Hardwaregrenze dieser Abnahme

Die Erstellungsumgebung besitzt keine CUDA-GPU. Daher wurde keine reale RTX-6000-Ausführung behauptet. Das Paket enthält `PIPELINE_SELF_TEST.bat`; dieser Test fordert jeden in `config.json` konfigurierten Worker gezielt an und besteht auf dem Zielrechner nur, wenn `gpu0` und `gpu1` beide tatsächlich rechnen und korrekte Ergebnisse liefern.

## Bedienabnahme 0.1.2

- Das Statusfenster bleibt nach Ausgabe und Fehler geöffnet.
- Python-Pfad, OFFLINE-Zustand und Exit-Code werden sichtbar gemeldet.

## Bedienabnahme 0.1.2

- Das Selbsttestfenster bleibt nach Erfolg und Fehler geöffnet.
- Fehlender Python-Pfad und der echte Exit-Code bleiben sichtbar.
- Bei Fehlern werden die drei relevanten Pipeline-/Worker-Logs genannt.
