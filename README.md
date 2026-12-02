# DiskRing

I/O disque pour .NET sur l'API **IoRing de Windows 11** (l'équivalent d'io_uring). Le thread qui soumet est
aussi le thread qui récolte : pas de callback, pas de continuation, pas de saut de thread.

```csharp
using var file = RingFile.Open(@"data.bin");          // overlapped + unbuffered
using var ring = new IoRing(depth: 128, bufferSize: 4096);

foreach (Block block in ring.Read(file, offsets))         // lectures aléatoires, ordre de complétion
    Process(block.Index, block.Data);

foreach (Block chunk in ring.Scan(file))                  // lecture séquentielle, ordre du fichier
    Process(chunk.Offset, chunk.Data);

Span<byte> buffer = ring.BeginWrite();                    // écriture zero-copy dans un slot du ring
Fill(buffer);
ring.CommitWrite(file, offset, buffer.Length);
ring.Flush(file);                                         // attend les écritures + FlushFileBuffers

using RingWriter writer = ring.CreateWriter(file);       // IBufferWriter<byte> séquentiel, write-behind
```

## Le problème : le coût par complétion

Avec io_uring comme avec IoRing, l'approche habituelle en .NET rend chaque complétion
au ThreadPool (`QueueUserWorkItem`). On économise des syscalls, mais on paie un saut de thread par I/O.

DiskRing ne cherche pas où exécuter la continuation : **il n'y a pas de continuation**.

## Le design en quatre décisions

1. **Pull, pas push.** Récolter une complétion, c'est l'étape suivante d'un `foreach`. Le code qui consomme
   les données tourne sur le thread qui possède le ring, inline, au moment où il le décide. Un énumérateur
   `ref struct` ne fait aucune allocation. Un `break` ou une exception draine proprement les opérations en vol.
2. **Le ring possède sa mémoire.** `depth` slots de `bufferSize` octets, alignés sur 4 KiB, pinnés et
   pré-enregistrés dans le kernel (`IORING_REF_REGISTERED`). Un slot porte au plus une opération en vol.
   Avec une file de complétion de taille 2 × `depth`, la file de soumission ne peut jamais être pleine et la
   file de complétion ne peut jamais déborder. Aucune gestion d'overflow n'est nécessaire.
3. **Des syscalls par lots.** `Build*` et `PopIoRingCompletion` sont des fonctions user-mode liées avec
   `[SuppressGCTransition]`. Seul `SubmitIoRing` entre dans le kernel : on soumet par lots (`depth/4`) et on
   se réveille par lots (`in-flight/4` complétions).
4. **Un ring par thread pour monter en charge.** Le parallélisme passe par la file NVMe, pas par des threads.
   Quand le coût kernel par I/O sature un cœur, on ajoute un ring sur un autre thread, sans aucun partage
   entre eux.

## Résultats

Ryzen 9 7950X (16C/32T), 64 Go, Samsung 9100 PRO 4 To (PCIe 5.0, volume BitLocker), Windows 11 build 26300
(HVCI actif), .NET 10.0.15. Conditions : cache froid à chaque run, chaque bloc lu vérifié, flush durable compté
dans le temps des écritures, médiane de 3 runs. Rapport complet :
bench/results/20261202-0118.md.

| Scénario | DiskRing | Meilleur .NET | Débit | CPU du process |
|---|---|---|---:|---|
| Lecture aléatoire 4 KiB | **1 056 591 IOPS** (32 rings) | 758 846 IOPS (`ReadAsync` NoBuffering QD128) | **1,39×** | 13,0 contre 17,1 µs/op |
| Lecture séquentielle 1 MiB | **12,5 Go/s** (1 ring) | 11,7 Go/s (`ReadAsync` NoBuffering QD8) | **1,07×** | 0,42 contre 0,94 cœur |
| Écriture séquentielle 1 MiB | **11,98 Go/s** (2 rings) | 11,20 Go/s (`WriteAsync` NoBuffering QD8) | **1,07×** | 1,96 contre 3,73 cœurs |
| Écriture aléatoire 4 KiB | 240 943 IOPS (32 rings) | **321 641 IOPS** (`Write` NoBuffering, 32 threads) | **0,75×** | 42,9 contre 49,6 µs/op |

**Ce qu'il faut retenir :**

- **Efficacité CPU.** Une lecture 4K coûte **5,1 µs** de CPU au process avec un ring (120K IOPS sur 0,61 cœur),
  contre 17 µs pour le meilleur .NET. En séquentiel, un seul ring sature le disque : 12,5 à 14,65 Go/s selon
  les runs, avec moins d'un demi-cœur.
- **Le « meilleur .NET » triche un peu.** Il a besoin du flag non documenté `(FileOptions)0x20000000`.
  Face à ce qu'on écrit avec les options publiques (`FileStream`, `RandomAccess` buffered), DiskRing fait
  **5,7×** en lecture aléatoire, **2,3×** en lecture séquentielle et **3,5×** en écriture séquentielle.
- **MemoryMappedFile** n'est jamais compétitif à froid : 7,6K IOPS sur 1 thread, 135K sur 32 threads, 1,9 Go/s
  en séquentiel. Un défaut de page, c'est une I/O à QD1.
- **L'écriture aléatoire est la limite honnête.** Elle plafonne vers ~270-280K IOPS quelle que soit la
  configuration de rings (balayage 8-32 threads × QD1-8 :
  bench/results/20261202-0119-random-write-sweep.md).
  La machine est alors saturée côté système (BitLocker, kernel, DPC). DiskRing y reste 2× plus sobre en CPU
  process par écriture (25 contre 50 µs/op à 8 threads × QD4), mais ne dépasse pas 32 threads synchrones.
- **Bruit de mesure.** Pendant les campagnes, ~7 cœurs étaient occupés par d'autres process.
  Cela pénalise surtout les configurations à 32 threads, et rend la colonne `sys cores`
  du rapport brut peu fiable.

## Ce que l'expérience a appris (Windows 11 build 26300, NVMe PCIe 5.0)

- **IoRing sur un handle synchrone sérialise tout** : ~13K IOPS quelle que soit la profondeur. `RingFile`
  ouvre donc toujours en `FILE_FLAG_OVERLAPPED`, et jamais via `File.OpenHandle`, qui lierait le handle à l'IOCP
  du ThreadPool.
- **Le plancher, c'est le chemin kernel par I/O**, pas l'API. Sur cette machine (HVCI actif, BitLocker,
  8 minifilters), une lecture 4K coûte ~5 µs de CPU au thread qui soumet, plus les DPC de complétion qui
  tombent sur le même cœur. Un ring plafonne donc vers ~120K IOPS par cœur, et on monte en charge avec un ring
  par thread. Ni la stratégie de réveil (1re complétion ou lot, spin-poll) ni les handles de fichiers
  enregistrés n'ont d'effet mesurable sur ce plancher.
- **L'écriture coûte deux fois plus cher que la lecture côté kernel** : ~11 µs par écriture 4K avec un ring,
  contre ~5 µs par lecture. Le travail se fait dans le thread qui soumet (chiffrement BitLocker et chemin NTFS).
  Un writer séquentiel sur un seul ring sature donc un cœur vers ~9 Go/s, et il faut deux rings pour
  atteindre le disque.
- **Les complétions sont visibles en user mode sans syscall** (spin-poll : latence QD1 de 57 µs contre 72 µs
  avec submit+wait). Le réglage existe (`SpinPolls`, interne) mais il est désactivé par défaut : il brûle un
  cœur pour 15 µs.
- **Piège NTFS : ne jamais mélanger accès caché et non caché sur un même fichier.** Après une seule passe
  buffered, même suivie d'une purge du cache, les lectures non cachées synchrones sur ce fichier passent
  de ~390K à ~8K IOPS, le temps que la section de cache soit libérée (en différé). Le bench utilise donc des
  fichiers séparés pour les deux familles d'API (`dotnet run ... -- diag` reproduit l'effet).
- **Purger le cache sans être admin** : ouvrir puis fermer un handle `FILE_FLAG_NO_BUFFERING` quand aucun
  handle caché n'est ouvert vide la section de cache du fichier. Cela permet des mesures « à froid » honnêtes
  pour FileStream et MemoryMappedFile.

## Lancer

```powershell
dotnet test tests/DiskRing.Tests -c Release
dotnet run -c Release --project bench/DiskRing.Bench -- probe        # hypothèses plateforme
dotnet run -c Release --project bench/DiskRing.Bench -- bench        # campagne complète (~10 min, ~100 Go de fichiers de test)
dotnet run -c Release --project bench/DiskRing.Bench -- bench --reps 1 --filter "Random read"
```

Options : `--dir` (défaut `<bench dir>`), `--reps`, `--seconds`, `--write-seconds`, `--data-gib`,
`--seq-gib`, `--seq-write-gib`, `--filter`, `--write-sweep` (ajoute le balayage threads × QD des écritures
aléatoires). Chaque campagne écrit son rapport dans `bench/results/`. Une campagne complète écrit ~150 Go sur
le disque testé.

## Limites et suite

- Windows 11 (22H2+ pour les écritures), process 64 bits. Un ring n'est pas thread-safe : c'est voulu.
- Pas encore d'API `async`. La suite logique est **un `await` par lot, pas par I/O** : `SetIoRingCompletionEvent`
  et un seul enregistrement de wait par lot gardent la boucle pull. Le saut de thread est alors amorti sur des
  centaines d'I/O au lieu d'être payé à chacune.
- Pas encore de scatter/gather (IoRing v4 : `BuildIoRingReadFileScatter`), ni de mélange lectures/écritures
  dans un même ring pendant une énumération (ex. copie de fichier zero-copy : transférer un slot lu
  directement en écriture).
