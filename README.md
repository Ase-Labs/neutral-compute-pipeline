# Neutral Compute Pipeline 0.1.2

## Überblick

Lokaler Hintergrunddienst, der die GPUs eines Rechners besitzt: Je konfigurierter GPU läuft genau ein langlebiger Worker-Prozess, sodass mehrere aufrufende Prozesse nicht jeweils einen eigenen CUDA-Kontext und PyTorch-Allocator pro GPU erzeugen. Clients schicken ausschließlich neutrale Array-Operationen (z. B. `matmul`, `topk`); die Daten laufen über Shared Memory, die Metadaten über eine lokale Named Pipe.

- **Status:** Alpha (0.1.2). Die automatisierten Tests laufen mit einem CPU-Worker; eine Abnahme auf echter CUDA-Hardware steht laut `RELEASE_ACCEPTANCE.md` noch aus (`PIPELINE_SELF_TEST.bat` auf dem Zielrechner).
- **Voraussetzungen:** Windows (Named Pipe; für Tests gibt es zusätzlich einen POSIX-Transport), Python 3.10 mit `numpy` und `torch` (CUDA-Build für GPU-Worker), für Tests `pytest`. Die `.bat`-Dateien erwarten den Interpreter unter `C:\Program Files\Python310\python.exe`.
- **Schnellstart:** Worker in `config.json` an die vorhandenen GPUs anpassen, dann `START_PIPELINE.bat`, `PIPELINE_STATUS.bat`, `PIPELINE_SELF_TEST.bat`, zum Beenden `STOP_PIPELINE.bat`. Tests ohne GPU: `python -m pytest`.
- **Lizenz:** MIT – siehe [`LICENSE`](LICENSE). Nutzung, Änderung und Weitergabe sind frei, auch kommerziell; der Urhebervermerk „Copyright (c) 2026 Ahmet Ase“ muss erhalten bleiben.

---

Eine eigenständige lokale Hintergrundpipeline für persistente numerische GPU-Arbeit. Sie kennt keine Projekte, Domänenobjekte, Modelle, Speicherverträge oder fachlichen Zustände. Auftraggeber senden ausschließlich neutrale Array-Operationen und entscheiden selbst, ob ein Ergebnis gültig ist.

## Zweck

Auf einem System mit mehreren unabhängigen aufrufenden Prozessen verhindert die Pipeline, dass jeder Prozess einen eigenen CUDA-Kontext und einen eigenen PyTorch-Allocator pro GPU erzeugt. Stattdessen besitzt genau ein langlebiger Worker jede konfigurierte GPU.

Standardkonfiguration für dieses Paket:

- `gpu0` besitzt `cuda:0`
- `gpu1` besitzt `cuda:1`
- maximal 80 % VRAM pro Worker-Prozess
- faire Warteschlange nach Auftraggeber-ID
- Shared Memory für Array-Daten
- lokale Named Pipe nur für Metadaten
- BLAKE2b-Prüfsummen für Ein- und Ausgaben
- automatische Wiederaufnahme eines abgestürzten Workers, höchstens dreimal

## Voraussetzungen

Es wird nichts installiert oder verändert. Verwendet wird der vorhandene Interpreter:

```text
C:\Program Files\Python310\python.exe
```

Benötigt werden nur die bereits vorhandenen Pakete `numpy` und `torch`.

## Start und Kontrolle

```text
START_PIPELINE.bat
PIPELINE_STATUS.bat
PIPELINE_SELF_TEST.bat
STOP_PIPELINE.bat
```

`START_PIPELINE.bat` startet den Dienst ohne dauerhaftes Konsolenfenster. Logs liegen ausschließlich in `logs\`.

Optionaler Autostart beim Anmelden:

```powershell
powershell -ExecutionPolicy Bypass -File .\INSTALL_AUTOSTART.ps1
```

## Python-Client

```python
import numpy as np
from pipeline_client import NeutralPipelineClient

client = NeutralPipelineClient(r"D:\neutral_compute_pipeline_v0_1_0\config.json")

left = np.random.default_rng(1).standard_normal((4096, 256), dtype=np.float32)
right = np.random.default_rng(2).standard_normal((256, 512), dtype=np.float32)

result, metadata = client.execute(
    "matmul",
    left,
    right,
    return_metadata=True,
)

print(result.shape)
print(metadata["worker_id"], metadata["runtime_seconds"])
```

Gezielte GPU-Auswahl ist möglich, ohne dass der Client selbst CUDA öffnet:

```python
result = client.execute("matmul", left, right, worker_id="gpu1")
```

## Unterstützte neutrale Operationen

- `copy`
- `matmul` für 2D-Gleitkommamatrizen
- `add`
- `multiply`
- `row_norm`
- `reduce_mean` mit `axis` und `keepdims`
- `pairwise_l2`
- `cosine_matrix`
- `topk` mit `k`, `largest` und `sorted`

Es gibt absichtlich keine Möglichkeit, beliebigen Python-Code an den Hintergrunddienst zu schicken.

## Zuständigkeit

Die Pipeline entscheidet nur:

- welcher konfigurierte Worker einen Auftrag erhält,
- wann er ausgeführt wird,
- ob Speicher- und Queue-Grenzen eingehalten werden,
- ob Ein- und Ausgangsprüfsummen stimmen,
- ob ein Worker neu gestartet werden muss.

Der aufrufende Prozess entscheidet weiterhin:

- welche Daten fachlich gültig sind,
- welche Operation angefordert wird,
- ob das Ergebnis übernommen oder verworfen wird,
- was gespeichert werden darf.

## Fehlerverhalten

`execute()` verwendet niemals stillschweigend CPU. Ist der Hintergrunddienst nicht verfügbar, wird `PipelineUnavailable` ausgelöst. Nur der ausdrücklich benannte Aufruf `execute_with_local_fallback()` rechnet lokal auf CPU weiter.

## Statusdaten

`PIPELINE_STATUS.bat` bleibt nach der Ausgabe offen. Auch OFFLINE- und Python-Fehler sowie der Exit-Code bleiben sichtbar, bis eine Taste gedrückt wird.

`PIPELINE_STATUS.bat` zeigt pro Worker:

- Bereitschaft und Fehlerzustand
- Gerätebezeichnung
- Warteschlangentiefe
- reservierten und freien Speicher
- letzte Laufzeit und letzten Auftragserfolg

## Bedienkorrektur 0.1.2

`PIPELINE_SELF_TEST.bat` bleibt jetzt nach Erfolg und Fehler geöffnet. Python-Pfad, Exit-Code und die relevanten Worker-Logs werden bei einem Fehler sichtbar genannt.

## Grenzen von Version 0.1.2

Die Pipeline beschleunigt nur ausreichend große Arbeitspakete. Viele winzige Einzelaufrufe können durch IPC und Prüfsummen langsamer sein als lokale CPU-Arbeit. Fachliche Batch-Grenzen bleiben deshalb Aufgabe des jeweiligen Clients.
