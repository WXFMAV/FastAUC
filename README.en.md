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
- $m = \#\{i : y_i > 0\}$: number of positives (`CountPositive`).
- $n - m$: number of negatives.
- Total pair count $P_{\text{total}} = \binom{n}{2} = \dfrac{n(n-1)}{2}$.

For any unordered pair $(i, j),\ i \ne j$, classify it into exactly one
of the following five categories:

| Category | Definition | Output column |
|---|---|---|
| Concordant | $s_i \ne s_j$ and $y_i \ne y_j$, and $\text{sign}(s_i - s_j) = \text{sign}(y_i - y_j)$ | `ConcordantPairs` |
| Discordant | $s_i \ne s_j$ and $y_i \ne y_j$, and $\text{sign}(s_i - s_j) = -\text{sign}(y_i - y_j)$ | `DiscordantPairs` |
| Tied on score only | $s_i = s_j$ and $y_i \ne y_j$ | `TiedScorePairs` |
| Tied on label only | $s_i \ne s_j$ and $y_i = y_j$ | `TiedLabelPairs` |
| Tied on both | $s_i = s_j$ and $y_i = y_j$ | `TiedBothPairs` |

They partition all pairs:
$$
\text{Concord} + \text{Discord} + \text{TiedScore} + \text{TiedLabel} + \text{TiedBoth} = P_{\text{total}}.
$$

### 3.2 AUC (Mann-Whitney rank-sum, positive = $y > 0$)

Sort all samples ascending by score. The $k$-th sample receives rank
$r_k \in [1, n]$. **Score ties** use average ranks: if a group of
samples shares score $s$, they all get the average rank
$\dfrac{r_{\min} + r_{\max}}{2}$.

Let
$$
R = \sum_{i:\ y_i > 0} r_i
$$
be the rank-sum of positives. Then the Mann-Whitney $U$ statistic and
AUC are:
$$
U = R - \frac{m(m+1)}{2}, \qquad
\boxed{\;\text{AUC} = \frac{U}{m \cdot (n-m)}\;}
$$

Interpretation: among all (positive, negative) pairs, AUC is the
fraction where the positive scores strictly higher; pairs with equal
scores contribute 0.5 each. Equivalently
$$
\text{AUC} = \frac{1}{m(n-m)} \sum_{\substack{i:\,y_i>0 \\ j:\,y_j\le 0}}
\Bigl[\,\mathbb{1}\{s_i > s_j\} + \tfrac{1}{2}\,\mathbb{1}\{s_i = s_j\}\,\Bigr].
$$

> For a binary label (e.g. `IsClicked` $\in \{0,1\}$) this is the
> standard binary AUC.
> For a continuous label (e.g. `MyFutureLeadRevenue`) this is the
> binarised AUC obtained by treating $y > 0$ as positive.

**Distributed implementation** (no global sort):

- Split the score domain into $K$ equi-frequency buckets
  $B_1, \ldots, B_K$ (edges from preprocessing).
- Phase 1: within each bucket, sort by score ascending and compute the
  local positive rank-sum $\text{LocalRankSumPos}_k$ with average-rank
  tie correction, plus bucket totals $n_k$ and positive counts $m_k$.
- Phase 2: walk buckets in order, maintain
  $\text{prefix\_n}_k = \sum_{j<k} n_j$, and accumulate
  $$
  R = \sum_{k=1}^{K} \bigl( \text{LocalRankSumPos}_k + \text{prefix\_n}_k \cdot m_k \bigr).
  $$
  Correctness: the global rank of a sample equals its in-bucket rank
  (starting at 1) plus the prefix offset.
- Score ties can only occur **within** a bucket (bucket edges are
  strictly increasing), so the average-rank correction is fully local.
  $R$ matches the result of a hypothetical global sort exactly — AUC is
  computed without discretisation error.

### 3.3 XAUC (pair-counting concordance)

XAUC is the unified metric for both binary and continuous labels:

$$
\boxed{\;\text{XAUC} = \frac{\text{Concord} + \tfrac{1}{2}\,\text{TiedScore}}{\text{Concord} + \text{Discord} + \text{TiedScore}}\;}
$$

Reading: the denominator excludes label-tied pairs (no direction
defined); in the numerator, score-tied pairs each contribute 0.5;
pairs with the same direction in score and label contribute 1,
opposite-direction pairs contribute 0. Equivalent probabilistic form:

$$
\text{XAUC} = \Pr\!\bigl[s_i > s_j \,\bigm|\, y_i > y_j\bigr]
            + \tfrac{1}{2}\,\Pr\!\bigl[s_i = s_j \,\bigm|\, y_i > y_j\bigr].
$$

Relation to **Somers' D**:
$$
D_{yx} = \frac{\text{Concord} - \text{Discord}}{\text{Concord} + \text{Discord} + \text{TiedScore}}
       = 2\,\text{XAUC} - 1.
$$

#### Bucket-grid estimator

Exact pair enumeration is $O(n^2)$. Bucketise score into $K$ buckets
and label into $L$ buckets; let $c_{k,\ell}$ be the count of samples
with `ScoreBucket = k` and `LabelBucket = ℓ`. **Cross-bucket pairs**
(different score bucket AND different label bucket) split by the
relative order of $(k, \ell)$:

$$
\widehat{\text{Concord}} = \sum_{k_1 < k_2} \sum_{\ell_1 < \ell_2} c_{k_1,\ell_1}\, c_{k_2,\ell_2}, \quad
\widehat{\text{Discord}} = \sum_{k_1 < k_2} \sum_{\ell_1 > \ell_2} c_{k_1,\ell_1}\, c_{k_2,\ell_2}.
$$

**Same score bucket, different label bucket** pairs are all score-ties:
$$
\widehat{\text{TiedScore}} = \sum_{k}\sum_{\ell_1 \ne \ell_2} c_{k,\ell_1}\, c_{k,\ell_2}.
$$

(Same-label-bucket pairs are label-ties and excluded from both
numerator and denominator.)

Substituting into the XAUC formula gives the estimate. With $K = L = 1000$
the discretisation error is far below business-level variability; for
binary labels $L$ naturally collapses to 2 (edges `[0, 1]`), yielding
exact binary XAUC.

#### Phase 1 / Phase 2 implementation

`MergeScoreBucketsReducer` walks buckets ascending by `ScoreBucket`
and maintains:

- `running`: cumulative `LabelBucket -> count` over all earlier score
  buckets, i.e. $\sum_{k' < k} c_{k', \cdot}$;
- `rowHist`: the current bucket's label histogram $c_{k, \cdot}$.

Update rule (pseudo-code, matches the script):

```text
// cross-bucket pairs against earlier score buckets
for (lb_i, c_i) in rowHist:
  for (lb_j, c_j) in running:
    if lb_j <  lb_i: concord  += c_i * c_j
    elif lb_j > lb_i: discord += c_i * c_j
    else:             tiedLabel += c_i * c_j

// within-bucket pairs are tied on score
for lb_i != lb_j in rowHist x rowHist (ordered): tiedScore += c_i * c_j
// (within rowHist, lb_i == lb_j pairs go into tiedBoth)

running += rowHist
```

Final answer:
$$
\text{XAUC} = \frac{\text{concord} + 0.5 \cdot \text{tiedScore}}{\text{concord} + \text{discord} + \text{tiedScore}}.
$$

### 3.4 AUC vs XAUC

| Aspect | `Auc` | `XAUC` |
|---|---|---|
| Algorithm | Mann-Whitney rank-sum, globally exact | Pair counting on a $K \times L$ bucket grid |
| Positive definition | $y_i > 0$ (binarised) | Uses the actual label magnitude |
| Binary label | = standard binary AUC | = `Auc` (only 2 label buckets) |
| Continuous label | Binarised discrimination | True continuous concordance |
| Score-tie handling | Average rank (exact) | Counted in `tiedScore`; contributes $\tfrac{1}{2}$ to numerator |
| Label-tie handling | Implicitly absorbed by the positive/negative split | Counted in `tiedLabel`; excluded from denominator |
| Cost | Phase-1 in-bucket sort + Phase-2 linear sweep | Same, plus one running histogram |

They are generally **different**. `XAUC` reflects the model's ability
to rank by magnitude, whereas `Auc` reflects only the ability to
discriminate `> 0` vs `<= 0`. For long-tailed positive distributions
`XAUC` is usually the stricter metric.

## 4. Parameters

Preprocess script
[xauc_auc_preprocess.script](xauc_auc_preprocess.script):

| Parameter | Default | Description |
|---|---|---|
| `@Grouptime` | `"2026-05-09"` | Partition date |
| `@InputPath` | template + `@Grouptime + ".ss"` | Input SStream path |
| `@OutputRoot` | `/shares/UDC/RnR/HLLM/hualin/train/scope/outputs/aggregate_xauc/` | Output directory (must end with `/`) |
| `@NumBuckets` | `1000` | Equi-frequency buckets per name; 0.1% resolution |
| `@SamplingRate` | `1.0` | First-level hash sampling, applied across the whole pipeline |
| `@BoundarySamplingRate` | `0.01` | Second-level sampling for boundary estimation (preprocess only) |
| `@LargeGroupThreshold` | `100000` | Threshold for `large_groups.tsv` |
| `@StreamExpiry` | `"60"` | SStream TTL in days |

Process script [xauc_auc_process.script](xauc_auc_process.script):

| Parameter | Default | Description |
|---|---|---|
| `@Grouptime` / `@InputPath` / `@OutputRoot` / `@SamplingRate` / `@StreamExpiry` | same as above | Must exactly match preprocess |
| `@InputEdgesPath` | `@OutputRoot` | Directory to `RESOURCE` artifact files from |
| `@InputEdgesBasename` | `"edges_bundle.tsv"` | Preprocess artifact |
| `@InputGroupIdMappingBasename` | `"group_id_mapping.tsv"` | Preprocess artifact |
| `@InputNameIdMappingBasename` | `"name_id_mapping.tsv"` | Preprocess artifact |
| `@NumGroupShards` | `"4"` | Number of shards `M` to split hot groups horizontally; larger = more parallelism but more memory |

> Score / Label bucket count is no longer controlled by a DECLARE.
> Step 2 reads the per-name edges array length directly from
> `edges_bundle.tsv`, so changing `@NumBuckets` in preprocess requires
> no change in process.

## 5. Running the pipeline

Run sequentially; Step 2 depends on Step 1 artifacts:

1. Open [xauc_auc_preprocess.script](xauc_auc_preprocess.script) in
   SCOPE Studio, set `@Grouptime` / `@InputPath` / `@OutputRoot`, and
   submit. After the job finishes, verify that
   `edges_bundle.tsv` / `group_id_mapping.tsv` / `name_id_mapping.tsv`
   all exist under `@OutputRoot`.
2. Open [xauc_auc_process.script](xauc_auc_process.script). Use the
   **exact same** `@Grouptime` / `@InputPath` / `@OutputRoot` and submit.
3. After the job finishes, read `aggregate_xauc.tsv` (human-readable)
   or consume `aggregate_xauc.ss` (downstream SStream).

## 6. How to read the "$y > 0$ AUC" for continuous labels

Open `aggregate_xauc.tsv`. Filter by `LabelName` for the target
continuous label (e.g. `MyFutureLeadRevenue`); locate the row by
`GroupId` / `ScoreName`:

- `Auc` column = binarised AUC with `Label > 0` as positive (rank-sum, exact).
- `XAUC` column = true continuous concordance (pair counting).

For binary labels (e.g. `IsClicked`) the two columns are identical.

## 7. Tuning

- **`@NumBuckets`**: at 1000 buckets the discretisation error is far
  below business variance — no need to go higher. For long-tailed labels
  with very few distinct positive values (e.g. `IsClicked` with `{0,1}`),
  the edges array naturally collapses to `0,1` and the effective bucket
  count is 2.
- **`@NumGroupShards`**: raise to 8 / 16 if hot groups dominate; lower
  to 1 for small datasets to reduce reduce-stage count.
- **`@BoundarySamplingRate`**: `0.01` is plenty for ~10B-row inputs.
  Raise to `0.1` for inputs below 1B rows for smoother boundaries.
- **`@SamplingRate`**: only for debugging / quick experiments. Keep at
  `1.0` for production runs.
