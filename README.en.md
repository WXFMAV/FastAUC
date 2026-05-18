# Distributed XAUC / AUC Pipeline

This folder contains two SCOPE scripts that form a two-step
"preprocess -> process" pipeline. Given a large
`(Score, Label, Group)` sample table, it computes **AUC** and **XAUC**
per `(Group, ScoreName, LabelName)` combination in a fully distributed
way.

| Script | Stage | Purpose |
|---|---|---|
| [xauc_auc_preprocess.script](xauc_auc_preprocess.script) | Step 1 / Preprocess | Single pass over the raw input. Produces equi-frequency bucket edges for every Score / Label, short-int id maps for Group / Name, and a list of large groups. |
| [xauc_auc_process.script](xauc_auc_process.script) | Step 2 / Process | Reads Step 1 artifacts via `RESOURCE`, runs a distributed K×M-sharded reduce to compute AUC + XAUC, writes `aggregate_xauc.ss` / `aggregate_xauc.tsv`. |

## 0. Why this pipeline

Target regime: **1B–100B rows × hundreds of Score columns × a few Label columns × tens of thousands of overlapping Group slices** (in practice ~10¹⁰ rows, ~200 scores, ~5 labels, ~10⁴ group ids; one sample belongs to many groups simultaneously). At this scale classical methods OOM or essentially never finish.

Let $N$ = total row count, $S$ = number of scores, $L$ = number of labels, $G$ = total distinct group ids, $\bar g$ = average groups per sample (overlap factor), $M$ = `NumGroupShards` (default 4), $K = L_b = 1000$ = score / label bucket counts. **Average samples per group $\approx N \bar g / G$.**

| Method | Description | Time complexity | Hotspot vertex memory | What happens at our scale |
|---|---|---|---|---|
| **Direct pair enumeration** | Two nested loops over all sample pairs | $O(S L G \cdot (N\bar g/G)^2)$ | $O(N\bar g/G)$ | $N{=}10^{10}, G{=}10^4, \bar g{=}10$ → one group has $\sim 10^7$ rows → $5{\times}10^{13}$ pairs; summed over $S L G \approx 10^7$ subsets: **completely infeasible** |
| **Global sort + rank-sum AUC** | Globally sort scores per `(g,s,l)`, accumulate positive ranks | $O(S L G \cdot (N\bar g/G) \log(N\bar g/G))$ | $O(N\bar g/G) \approx$ **a few GB per reducer** | $S L G \approx 10^7$ hotspot reducers, ~10⁷ rows each: **single-vertex OOM + scheduler thrash, essentially does not finish** |
| **Quantize score first, then global sort** | Compress score into int bucket id, then rank-sum | Same | Same | Quantization only compresses transport; the per-`(g,s,l)` sort is still a single-reducer hotspot. OOM risk unresolved. |
| **Traditional XAUC: merge-sort inversions** | Global sort, count inversions via merge sort | $O(S L G \cdot (N\bar g/G) \log(N\bar g/G))$ | Same | Same as rank-sum; **hundreds of scores × tens of thousands of groups amplify the bottleneck**. |
| **This pipeline (bucketise + K×M parallel reduce)** | Precompute bucket edges → Processor fans out by `(ScoreName, GroupShard)` → Phase-1 in-bucket reduce → Phase-2 cross-bucket merge | Phase-1: total $O(N\bar g \log(N\bar g/(GMK)))$ spread across $\sim SKM$ partitions; Phase-2: $O(S L G \cdot K L_b)$, **independent of $N$** | $\sim N\bar g / (GMK)$ rows + one $L_b$ histogram | No global sort, no single-reducer hotspot |

### Memory / speed estimate (vs. the global-sort baseline)

Take $N = 10^{10}, S = 200, L = 5, G = 10^4, \bar g = 10, M = 4, K = L_b = 1000$.

| Metric | Global-sort baseline | This pipeline | Improvement |
|---|---|---|---|
| Hotspot reducer state | $N\bar g / G \approx 10^7$ rows ≈ **1–2 GB** | $N\bar g/(GMK) \approx 2.5{\times}10^3$ rows ≈ **tens of KB** | **~10⁵× memory** |
| Hotspot vertex serial time | $\sim 10^7 \log 10^7 \approx 2.3{\times}10^8$ ops | $\sim 2.5{\times}10^3 \log \approx 3{\times}10^4$ ops | **~10× per vertex** |
| Hotspot vertex count | $S L G \approx 10^7$ (all large-state hotspots) | Phase-1 has $\approx S G M K = 8{\times}10^9$ keys, merged by SCOPE into a few thousand balanced vertices | Hotspot → evenly balanced |
| End-to-end wall time | OOM retries; does not finish in practice | Order of an hour | From "does not finish" → "reproducibly schedulable" |
| OOM risk | High: hotspot state ≫ vertex memory | Negligible: state becomes independent cross-bucket shuffle | — |

Notes:
- This pipeline's **AUC is numerically identical to the global-sort result** (bucket edges are strictly ascending so cross-bucket score-ties cannot occur; average-rank tie correction is local). **Not an approximation.**
- **XAUC** is a bucket-grid estimator; with $K = L_b = 1000$ the discretisation error is far below business variance. For binary labels $L_b$ collapses to 2 and the result is exact.
- **Many scores × many labels add almost no per-row work**: classical methods need a separate sort per `(score, label, group)`; this pipeline's Processor fans them all out together and only reduces once.
- **Overlapping groups cost nothing extra**: the $\bar g$ groups a sample belongs to ride as a `GroupIdsCsv` from Phase-1 to Phase-2 and are only expanded there — no cross join.
- **Cross-bucket shuffle is just $\sim K$ rows × (BucketPos + LocalRankSumPos + LabelHist)** — decoupled from $N$.

## 1. Data Model

### Input SStream
Both scripts read the same raw SStream with schema:

```
Grouptime : string                       // partition date, e.g. "2026-05-09"
SampleId  : string                       // used for hash sampling
GroupMap  : MAP<string, string>          // GroupName -> GroupId (multiple slices)
ScoreMap  : MAP<string, double?>         // ScoreName -> ScoreValue
LabelMap  : MAP<string, double?>         // LabelName -> LabelValue
```

Each row = one sample. A single sample can belong to multiple group
dimensions simultaneously (e.g. channel, country, modelVersion); AUC /
XAUC is computed independently for each. Multiple Score and Label
columns are supported.

### Intermediate Files (Step 1 outputs / Step 2 inputs)
All under `@OutputRoot`. Each file is tiny (< a few MB) and is pulled
to every Step 2 vertex via `RESOURCE`.

| File | Schema | Purpose |
|---|---|---|
| `edges_bundle.tsv` | `Kind \t Name \t EdgesCsv` | Kind is `S` / `L`. `EdgesCsv` is each bucket's **LowerEdge**, ascending, comma-joined. Step 2 uses it to map values into bucket ids. |
| `group_id_mapping.tsv` | `GroupType \t GroupName \t GroupId \t GroupShortId` | Compresses string `GroupId` into an int used as reducer key. |
| `name_id_mapping.tsv` | `Kind \t Name \t ShortId` | Compresses each `ScoreName` / `LabelName` into an int. |
| `boundaries.ss` / `boundaries.tsv` | debug view | One row per `(Kind, Name, BucketIdx, LowerEdge, UpperEdge, AvgValue, Cnt)`; useful for manual sanity checks. |
| `large_groups.tsv` | large-group list | Groups with sample count >= `LargeGroupThreshold`. Step 2 limits expensive XAUC computation to this set. |
| `raw_sample_top10000.tsv` | input sample | For inspecting raw input format. |

### Final Output (Step 2)
`@OutputRoot + aggregate_xauc.ss` (SStream) and
`@OutputRoot + aggregate_xauc.tsv` (TSV with header — open it directly).
One row per `(Grouptime, Group, ScoreName, LabelName)`:

| Column | Meaning |
|---|---|
| `Grouptime` | Partition date |
| `GroupType` / `GroupName` / `GroupId` | Slice dimension and its value |
| `ScoreName` / `LabelName` | Score / label column being evaluated |
| `SumScore` / `AvgScore` / `MinScore` / `MaxScore` | Score aggregates |
| `SumLabel` / `AvgLabel` / `MinLabel` / `MaxLabel` | Label aggregates |
| `CountSample` | Total sample count |
| `CountPositive` | Count of samples with `Label > 0` |
| **`Auc`** | **Mann-Whitney rank-sum AUC with positives defined as `Label > 0`.** For binary labels this equals `XAUC`; for continuous labels this is the binarised AUC (treating `>0` as positive). |
| **`XAUC`** | **Unified pair-counting concordance** over the `(ScoreBucket × LabelBucket)` grid. Formula: `(concord + 0.5*tiedScore) / (concord + discord + tiedScore)`. For continuous labels this measures ranking ability over actual magnitudes. |
| `ConcordantPairs` / `DiscordantPairs` / `TiedScorePairs` / `TiedLabelPairs` / `TiedBothPairs` | Raw pair counts behind `XAUC`, for diagnostics. |

> Placeholder columns `VarScore` / `P05Score` / `P50Score` / `P95Score`
> / `P05Label` / `P50Label` / `P95Label` are currently always 0.0;
> they exist to keep schema compatibility.

## 2. Algorithm Overview

### Edge extraction (preprocess)
- For every `ScoreName` and `LabelName` run a separate
  `REDUCE ... USING SortQuantileReducer` with `numBuckets` defaulting to
  1000 — **equi-frequency** bucketisation.
- Label side uses `splitAtZero=true`: `BucketIdx=0` is reserved for
  `value <= 0`; positives are then quantile-bucketised among themselves.
  Score side uses `splitAtZero=false` and bucketises the entire range.
- To bound reducer memory, `Raw` is first hash-sampled at
  `@SamplingRate * @BoundarySamplingRate` (default `1.0 * 0.01 = 1%`).
  With 1000 buckets the discretisation error is far below sampling noise.
- `ConcatEdgesReducer` then joins each name's LowerEdge sequence into a
  single CSV line written to `edges_bundle.tsv`. The same job also
  assigns int short ids to all `GroupId` / `Name` values.

### Bucketisation + two-phase reduce (process)
1. **`ExplodeByScoreGroupShard`** (Processor)
   Each raw sample fans out into multiple rows:
   - For every `ScoreName`, compute `ScoreBucket = BucketIndex(scoreEdges, scoreValue)`.
   - For every `LabelName`, compute `LabelBucket = BucketIndex(labelEdges, labelValue)`,
     and serialise into a single column `LabelEntries = "lid:lb:lv,lid:lb:lv,..."`.
   - Hash the group by `gid % NumGroupShards` (M, default 4) to split
     hot groups horizontally.
   - Output columns: `Grouptime, ScoreShortId, ScoreBucket, GroupShard, ScoreValue, GroupIdsCsv, LabelEntries`.

   `BucketIndex` treats `edges[]` as a sorted **LowerEdge** array, with
   bucket `k` spanning `[edges[k], edges[k+1])`. Implemented as
   `UpperBound(v) - 1`, clamped to `[0, edges.Length-1]`.

2. **Phase 1: `BucketShardLocalReducer`**
   `ON Grouptime, ScoreShortId, ScoreBucket, GroupShard PRESORT ScoreValue ASC`.
   - Within one bucket × shard, walk samples ascending by `ScoreValue`
     and maintain per `(GroupId, LabelName)`:
     - In-bucket sample count, positive count (`lv > 0`),
       local rank-sum with average-rank tie correction.
     - In-bucket `LabelBucket` histogram serialised as `"lb:count,lb:count,..."`.
   - Output columns: `Grouptime, ScoreShortId, ScoreBucket, GroupShortId,
     LabelShortId, BucketTotal, BucketPos, LocalRankSumPos, LabelHistCsv,
     SumScore, MinScore, MaxScore, SumLabel, MinLabel, MaxLabel`.

3. **Phase 2: `MergeScoreBucketsReducer`**
   `ON Grouptime, ScoreShortId, GroupShortId, LabelShortId PRESORT ScoreBucket ASC`.
   Single sweep that computes two things:
   - **AUC** (rank-sum): accumulate
     `R = Σ (LocalRankSumPos + prefix_n * BucketPos)`, then
     `U = R - m(m+1)/2`, `Auc = U / (m * (n - m))`. Positive = `lv > 0`.
     For binary labels this is the exact binary AUC.
   - **XAUC** (pair counting): maintain a running
     `LabelBucket -> count` dictionary equal to the cumulative label
     histogram across all earlier score buckets. When a new bucket
     (strictly larger ScoreBucket) arrives:
     ```
     for (lb_i, c_i) in row_hist:
       for (lb_j, c_j) in running:        // lb_j is from a smaller score bucket
         if lb_j < lb_i: concord  += c_i*c_j
         elif lb_j > lb_i: discord += c_i*c_j
         else:             tiedLabel += c_i*c_j
     ```
     Pairs within the same ScoreBucket are score-ties and go into a
     separate `tiedScore` counter. Finally
     `XAUC = (concord + 0.5*tiedScore) / (concord + discord + tiedScore)`.

   Why two phases: only `BucketPos + LocalRankSumPos + LabelHist` cross
   bucket boundaries, parallelism is `K × M`, and the only sorting is
   inside individual buckets — no global sort over the whole 10B-row
   input.

## 3. Math: Definitions and Formulas

### 3.1 Notation

Fix a `(Grouptime, GroupId, ScoreName, LabelName)` subset. Let:

- $n$: total number of samples (`CountSample`).
- $s_i$: score of sample $i$ (`ScoreValue`).
- $y_i$: label of sample $i$ (`LabelValue`).
- $m = \lvert\{i : y_i > 0\}\rvert$: number of positives (`CountPositive`).
- $n - m$: number of negatives.
- Total pair count $P_{\text{total}} = \binom{n}{2} = \dfrac{n(n-1)}{2}$.

For any unordered pair $(i, j),\ i \ne j$, classify it into exactly one
of the following five cat