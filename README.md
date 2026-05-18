# XAUC / AUC 分布式计算管线

本目录包含两个 SCOPE 脚本，组成一条「预处理 -> 主算」两步管线，对大规模
`(Score, Label, Group)` 样本表分布式地计算每个 `(Group, ScoreName, LabelName)`
组合下的 **AUC** 和 **XAUC**。

| 脚本 | 阶段 | 作用 |
|---|---|---|
| [xauc_auc_preprocess.script](xauc_auc_preprocess.script) | Step 1 / Preprocess | 扫一遍原始数据，产出每个 Score / Label 的分位桶边界、Group 与名称的短整型 ID 映射，以及大组清单 |
| [xauc_auc_process.script](xauc_auc_process.script) | Step 2 / Process | 读取 Step 1 的产物作为 RESOURCE，分布式 K×M 切分计算 AUC + XAUC，最终输出 `aggregate_xauc.ss` / `aggregate_xauc.tsv` |

## 0. 为什么需要这条管线

目标场景：**十亿~百亿样本 × 几百个 Score × 数个 Label × 几万个重叠的 Group 切片**（实际跑到 ~10¹⁰ 行、~200 个 score、~5 个 label、~10⁴ 个 group id，且同一样本同时属于多个 group）。对这个量级传统方法要么 OOM，要么几乎跑不出。

记 $N$ = 总样本行数、$S$ = score 列数、$L$ = label 列数、$G$ = group id 总量、$\bar g$ = 单个样本平均命中的 group 数（overlap 倍数）、$M$ = `NumGroupShards`（默认 4）、$K = L_b = 1000$ 为 score / label 桶数。**单个平均 group 中的样本数 $\approx N \bar g / G$**。

| 方法 | 描述 | 时间复杂度 | 热点 vertex 内存 | 在本量级下的下场 |
|---|---|---|---|---|
| **直接 pair 枚举 AUC/XAUC** | 两层循环枚举所有样本对 | $O(S L G \cdot (N\bar g/G)^2)$ | $O(N\bar g/G)$ | $N{=}10^{10}, G{=}10^4, \bar g{=}10$ 时单个组 $\sim 10^7$ 行 → $5{\times}10^{13}$ pair，**所有 $S{\cdot}L{\cdot}G \approx 10^7$ 个组加起来完全不可能** |
| **全局排序 + rank-sum AUC** | 每个 `(g,s,l)` 全局排序 score 后累加正例 rank | $O(S L G \cdot (N\bar g/G) \log(N\bar g/G))$ | $O(N\bar g/G) \approx$ **几 GB 单 reducer** | $S L G \approx 10^7$ 个热点 reducer、每个~10⁷ 行：**单 vertex OOM + 调度拥塞，几乎跑不出** |
| **先量化 score 再全局 sort** | score 压成 int bucket 后走 rank-sum | 同上 | 同上 | 量化只压缩传输，单点排序热点未解，OOM 风险依旧 |
| **传统 XAUC：merge-sort 数逆序** | 全局 sort 后用 merge sort 数 inversions | $O(S L G \cdot (N\bar g/G) \log(N\bar g/G))$ | 同上 | 同 rank-sum，**上百个 score 乘上几万个 group 进一步放大问题** |
| **本管线（分桶 + K×M 并行 reduce）** | 预处理算桶边界 → Processor 按 `(ScoreName, GroupShard)` fan-out → Phase-1 桶内 reduce → Phase-2 跨桶 merge | Phase-1：总 $O(N\bar g \log(N\bar g/(GMK)))$ 平均并行到 $\sim SKM$ 份；Phase-2：$O(S L G \cdot K L_b)$ 与 $N$ 无关 | $\sim N\bar g / (GMK)$ 行 + 一个 $L_b$ 直方图 | 无全局 sort、无单 reducer 热点 |

### 内存 / 速度预估（与“全局 sort”基线对比）

取 $N = 10^{10}, S = 200, L = 5, G = 10^4, \bar g = 10, M = 4, K = L_b = 1000$。

| 指标 | 全局 sort 基线 | 本管线 | 提升 |
|---|---|---|---|
| 热点 reducer 状态 | $N\bar g / G \approx 10^7$ 行 ≈ **1–2 GB** | $N\bar g/(GMK) \approx 2.5{\times}10^3$ 行 ≈ **几十 KB** | **~10⁵× 内存** |
| 热点 vertex 串行时间 | $\sim 10^7 \log 10^7 \approx 2.3{\times}10^8$ ops | $\sim 2.5{\times}10^3 \log \approx 3{\times}10^4$ ops | **~10× 单 vertex** |
| 热点 vertex 数 | $S L G \approx 10^7$（全部大状态热点） | Phase-1 并行 $\approx S G M K = 8{\times}10^9$ 个 key，由 SCOPE 合并为几千 vertex | 热点 → 均匀平铺 |
| 端到端 wall time | OOM 重跳；实测跑不出 | 单位小时级 | 从“跑不出” → “可重复调度” |
| OOM 风险 | 高：单 reducer 状态 ≫ vertex 内存 | 极低：状态转为独立跨桶 shuffle | — |

补充说明：
- 本管线的 **AUC 与全局排序结果数值上完全一致**（桶边界严格升序保证跨桶不产生 score tie，average-rank 修正在桶内完成），不是近似。
- **XAUC** 为桶网格近似，$K = L_b = 1000$ 时离散化误差 << 业务波动；二值 label 时 $L_b$ 自然退化为 2，结果精确。
- **多 Score × 多 Label 几乎未增加单行重量**：传统方法需要对每个 `(score, label, group)` 重新走一轮排序；本管线的 Processor 一次 fan-out 同时展开所有 score / label / group，后面只 reduce 一轮。
- **重叠 Group 机制不扎**：单样本附带的 $\bar g$ 个 group id 仅以 `GroupIdsCsv` 跳过 Phase-1 到 Phase-2 时才拆解，不需要 cross join。
- **跨桶 shuffle 仅 $\sim K$ 行 × (BucketPos + LocalRankSumPos + LabelHist)**，与 $N$ 解耦。

## 1. 数据模型

### 输入 SStream
两个脚本读同一个原始 SStream，schema：

```
Grouptime : string                       // 日期分区，例如 "2026-05-09"
SampleId  : string                       // 用于哈希采样
GroupMap  : MAP<string, string>          // GroupName -> GroupId（多种切片）
ScoreMap  : MAP<string, double?>         // ScoreName -> ScoreValue
LabelMap  : MAP<string, double?>         // LabelName -> LabelValue
```

每行 = 一条样本。一条样本可同时挂在多个 group 维度上（例如 channel、country、
modelVersion），对每个维度计算独立的 AUC / XAUC。Score / Label 都允许多列。

### 中间文件（Step 1 输出 / Step 2 输入）
全部位于 `@OutputRoot` 目录下，体积都很小（< 几 MB），由 Step 2 通过 `RESOURCE`
拉到每个 vertex 本地。

| 文件 | Schema | 用途 |
|---|---|---|
| `edges_bundle.tsv` | `Kind \t Name \t EdgesCsv` | Kind 为 `S` / `L`。EdgesCsv 是每个桶的 **LowerEdge** 升序、CSV 拼接。Step 2 据此把样本值映射到桶 ID |
| `group_id_mapping.tsv` | `GroupType \t GroupName \t GroupId \t GroupShortId` | 把字符串 GroupId 压成 int，用作 reducer key |
| `name_id_mapping.tsv` | `Kind \t Name \t ShortId` | ScoreName / LabelName 同样压成 int |
| `boundaries.ss` / `boundaries.tsv` | 调试视图 | 每行 `(Kind, Name, BucketIdx, LowerEdge, UpperEdge, AvgValue, Cnt)`，便于人肉检查分桶 |
| `large_groups.tsv` | 大组清单 | 样本量 >= `LargeGroupThreshold` 的 group，Step 2 在此基础上只算这些组的 XAUC |
| `raw_sample_top10000.tsv` | 输入抽样 | 用于排查原始数据格式 |

### 最终输出（Step 2）
`@OutputRoot + aggregate_xauc.ss` (SStream) 与 `@OutputRoot + aggregate_xauc.tsv`
（带表头的 TSV，直接打开就能看），每行一个 `(Grouptime, Group, ScoreName, LabelName)`：

| 列 | 含义 |
|---|---|
| `Grouptime` | 日期分区 |
| `GroupType` / `GroupName` / `GroupId` | 切片维度与具体取值 |
| `ScoreName` / `LabelName` | 评测的分数列名 / 标签列名 |
| `SumScore` / `AvgScore` / `MinScore` / `MaxScore` | Score 的汇总统计 |
| `SumLabel` / `AvgLabel` / `MinLabel` / `MaxLabel` | Label 的汇总统计 |
| `CountSample` | 总样本数 |
| `CountPositive` | `Label > 0` 的样本数（正例数） |
| **`Auc`** | **Mann-Whitney rank-sum AUC，正例 = `Label > 0`**。对二值 label 等同于 XAUC；对连续 label 是「`>0` 作为正例」的二值化 AUC |
| **`XAUC`** | **统一的 pair-counting concordance**：基于 `(ScoreBucket × LabelBucket)` 网格统计 concord / discord / tied，公式 `(concord + 0.5*tiedScore) / (concord + discord + tiedScore)`。对连续 label 反映对相对大小的排序能力 |
| `ConcordantPairs` / `DiscordantPairs` / `TiedScorePairs` / `TiedLabelPairs` / `TiedBothPairs` | XAUC 的原始 pair 计数，便于排查 |

> 占位列 `VarScore` / `P05Score` / `P50Score` / `P95Score` / `P05Label` / `P50Label`
> / `P95Label` 当前一律写 0.0，保留 schema 兼容性。

## 2. 算法概述

### 边界提取（preprocess）
- 对每个 ScoreName / LabelName 单独走 `REDUCE ... USING SortQuantileReducer`，
  `numBuckets` 默认 1000，做 **equi-frequency** 等频分桶。
- Label 端 `splitAtZero=true`：BucketIdx=0 专门保留给 `value <= 0`，正值部分再分位。
  Score 端 `splitAtZero=false`，整段直接分位。
- 为了控制 reducer 内存，先在 `Raw` 上做 `@SamplingRate * @BoundarySamplingRate`
  的二级哈希采样（默认 1.0 * 0.01 = 1%）。1000 桶对 XAUC 的方差远小于采样误差。
- 然后用 `ConcatEdgesReducer` 把每个 name 的 LowerEdge 序列拼成一行 CSV，写入
  `edges_bundle.tsv`。同时给所有 GroupId / Name 分配 int short id。

### 桶化 + 两阶段 reduce（process）
1. **`ExplodeByScoreGroupShard`**（Processor）  
   每条原样本 → 多行展开：
   - 对每个 ScoreName 计算 `ScoreBucket = BucketIndex(scoreEdges, scoreValue)`；
   - 对每个 LabelName 计算 `LabelBucket = BucketIndex(labelEdges, labelValue)`，
     压成字符串 `"lid:lb:lv,lid:lb:lv,..."` 整段塞进单列 `LabelEntries`；
   - 按 `gid % NumGroupShards` 把组横向切 M 份（默认 4），缓解大组热点；
   - 输出列：`Grouptime, ScoreShortId, ScoreBucket, GroupShard, ScoreValue, GroupIdsCsv, LabelEntries`。

   `BucketIndex` 把 edges 当作 **LowerEdge 数组**，桶 k 区间 `[edges[k], edges[k+1])`。
   实现等价于 `UpperBound(v) - 1`，clamp 到 `[0, edges.Length-1]`。

2. **Phase-1：`BucketShardLocalReducer`**  
   `ON Grouptime, ScoreShortId, ScoreBucket, GroupShard PRESORT ScoreValue ASC`。
   - 在桶 + shard 内按 ScoreValue 升序扫一遍，对每个 `(GroupId, LabelName)` 维护：
     - 桶内样本数 / 正例数（lv>0）/ 局部 rank-sum（含 average-rank tie 修正）；
     - 桶内的 LabelBucket histogram（`"lb:count,lb:count,..."`）。
   - 输出列：`Grouptime, ScoreShortId, ScoreBucket, GroupShortId, LabelShortId,
     BucketTotal, BucketPos, LocalRankSumPos, LabelHistCsv, SumScore, MinScore,
     MaxScore, SumLabel, MinLabel, MaxLabel`。

3. **Phase-2：`MergeScoreBucketsReducer`**  
   `ON Grouptime, ScoreShortId, GroupShortId, LabelShortId PRESORT ScoreBucket ASC`。
   一次扫描完成两件事：
   - **AUC**（rank-sum）：累计 `R = Σ (LocalRankSumPos + prefix_n * BucketPos)`，
     `U = R - m(m+1)/2`，`Auc = U / (m * (n-m))`，正例定义 `lv > 0`，对二值 label
     退化为标准二分 AUC。
   - **XAUC**（pair-counting）：维护 running `LabelBucket -> count` 字典 = 之前所有
     score bucket 累计的标签桶直方图。来一行新桶（ScoreBucket 严格更大）时：
     ```
     for (lb_i, c_i) in row_hist:
       for (lb_j, c_j) in running:        // lb_j 来自更小的 score bucket
         if lb_j < lb_i: concord  += c_i*c_j
         elif lb_j > lb_i: discord += c_i*c_j
         else:             tiedLabel += c_i*c_j
     ```
     同一 ScoreBucket 内的 pair 是 score-tied，单独累到 `tiedScore`。
     最终 `XAUC = (concord + 0.5*tiedScore) / (concord + discord + tiedScore)`。

   两阶段的好处：跨桶仅传 `BucketPos + LocalRankSumPos + LabelHist`，规模 K×M 倍并行，
   桶内才需要排序，避免 10B 级输入做一次全局排序。

## 3. 数学原理与公式

### 3.1 记号

对一个固定的 `(Grouptime, GroupId, ScoreName, LabelName)` 子集，记：

- $n$：样本总数（`CountSample`）。
- $s_i$：第 $i$ 个样本的 score（`ScoreValue`）。
- $y_i$：第 $i$ 个样本的 label（`LabelValue`）。
- $m = \lvert\{i : y_i > 0\}\rvert$：正例数（`CountPositive`）。
- $n - m$：负例数。
- 总样本对数 $P_{\text{total}} = \binom{n}{2} = \dfrac{n(n-1)}{2}$。

对任意一对样本 $(i, j),\ i \ne j$，根据 score 与 label 的相对关系把它归入以下五类之一（不重不漏）：

| 类别 | 定义 | 列名 |
|---|---|---|
| Concordant | $s_i \ne s_j$ 且 $y_i \ne y_j$，且 $\text{sign}(s_i - s_j) = \text{sign}(y_i - y_j)$ | `ConcordantPairs` |
| Discordant | $s_i \ne s_j$ 且 $y_i \ne y_j$，且 $\text{sign}(s_i - s_j) = -\text{sign}(y_i - y_j)$ | `DiscordantPairs` |
| Tied on score only | $s_i = s_j$ 且 $y_i \ne y_j$ | `TiedScorePairs` |
| Tied on label only | $s_i \ne s_j$ 且 $y_i = y_j$ | `TiedLabelPairs` |
| Tied on both | $s_i = s_j$ 且 $y_i = y_j$ | `TiedBothPairs` |

显然
$$
\text{Concord} + \text{Discord} + \text{TiedScore} + \text{TiedLabel} + \text{TiedBoth} = P_{\text{total}}.
$$

### 3.2 AUC（Mann-Whitney rank-sum，正例 = $y > 0$）

把样本按 score 升序排序，第 $k$ 个样本得到排名 $r_k \in [1, n]$。**ties on score** 用 average rank 处理：若一组样本得分都等于 $s$，则它们共享平均排名 $\dfrac{r_{\min}+r_{\max}}{2}$。

设正例 score 排名之和：
$$
R = \sum_{i: y_i > 0} r_i.
$$

Mann-Whitney $U$ 统计量与 AUC：
$$
U = R - \frac{m(m+1)}{2}, \qquad
\boxed{\;\text{AUC} = \frac{U}{m \cdot (n-m)}\;}
$$

含义：在所有「一正一负」的样本对中，正例 score 严格大于负例的占比；score 相等的 pair 各贡献 0.5。等价于
$$
\text{AUC} = \frac{1}{m(n-m)} \sum_{\substack{i:\,y_i>0 \\ j:\,y_j\le 0}}
\Bigl[\,\mathbb{1}\{s_i > s_j\} + \tfrac{1}{2}\,\mathbb{1}\{s_i = s_j\}\,\Bigr].
$$

> 对二值 label（如 `IsClicked`，取值 $\{0,1\}$），这就是标准 binary AUC。
> 对连续 label（如 `MyFutureLeadRevenue`），它是「把 $y > 0$ 当正例」的二值化 AUC。

**分布式实现要点**（Phase-1 / Phase-2，无全局排序）：

- 把 score 域切成 $K$ 个等频桶 $B_1, \ldots, B_K$（边界来自预处理）。
- Phase-1 在桶内对样本按 score 升序、用 average rank 计算桶内正例 rank 之和
  $\text{LocalRankSumPos}_k$，并统计桶内总数 $n_k$、正例数 $m_k$。
- Phase-2 按桶序遍历，维护前缀和 $N^{<}_k = \sum_{j<k} n_j$，累加
  $$
  R = \sum_{k=1}^{K} \bigl( \text{LocalRankSumPos}_k + N^{<}_k \cdot m_k \bigr).
  $$
  正确性：桶内排名 $r_k$（从 1 起）加上前缀偏移 $N^{<}_k$ 就是全局排名。
- 桶内的 average-rank tie 修正在 Phase-1 局部完成，跨桶不可能产生 score tie（因为
  桶边界严格升序），所以 $R$ 与全局精确排序结果一致，AUC 无误差。

### 3.3 XAUC（pair-counting concordance）

XAUC 统一适用于二值与连续 label，公式：

$$
\boxed{\;\text{XAUC} = \frac{\text{Concord} + \tfrac{1}{2}\,\text{TiedScore}}{\text{Concord} + \text{Discord} + \text{TiedScore}}\;}
$$

直观解读：分母去掉 label tie（无方向可言）后，分子里 score tie 各按一半计；
score 与 label 同向计一个、反向计一个。等价表述：

$$
\text{XAUC} = \Pr\!\bigl[s_i > s_j \,\bigm|\, y_i > y_j\bigr]
            + \tfrac{1}{2}\,\Pr\!\bigl[s_i = s_j \,\bigm|\, y_i > y_j\bigr].
$$

与著名的 **Somers' D** 关系：
$$
D_{yx} = \frac{\text{Concord} - \text{Discord}}{\text{Concord} + \text{Discord} + \text{TiedScore}}
       = 2\,\text{XAUC} - 1.
$$

#### 桶网格近似

精确按样本枚举 pair 是 $O(n^2)$，不可行。把 score 切 $K$ 桶、label 切 $L$ 桶后，
记 $c_{k,\ell}$ 为「score 在桶 $k$、label 在桶 $\ell$」的样本计数。
**跨桶 pair**（不同 score 桶且不同 label 桶）按 $(k, \ell)$ 的相对大小关系来分类：

$$
\widehat{\text{Concord}} = \sum_{k_1 < k_2} \sum_{\ell_1 < \ell_2} c_{k_1,\ell_1}\, c_{k_2,\ell_2}, \quad
\widehat{\text{Discord}} = \sum_{k_1 < k_2} \sum_{\ell_1 > \ell_2} c_{k_1,\ell_1}\, c_{k_2,\ell_2}.
$$

**同 score 桶不同 label 桶** 的 pair 全部算作 score-tie：
$$
\widehat{\text{TiedScore}} = \sum_{k}\sum_{\ell_1 \ne \ell_2} c_{k,\ell_1}\, c_{k,\ell_2}.
$$

（同 label 桶内的 pair 一律 label-tie，不进入分子分母。）

代回上面 XAUC 公式即得估计值。$K = L = 1000$ 桶时离散化误差远小于业务波动；
对二值 label，$L$ 自然退化为 2（edges 数组 `[0, 1]`），等同于精确二分类 XAUC。

#### Phase-1 / Phase-2 实现

`MergeScoreBucketsReducer` 按 ScoreBucket 升序扫描时维护：

- `running`：之前所有 score 桶累计的 `LabelBucket -> count` 字典 = $\sum_{k' < k} c_{k', \cdot}$；
- 当前桶传上来的 label histogram `rowHist` = $c_{k, \cdot}$。

更新规则（伪代码，与脚本一致）：

```text
// cross-bucket pairs against earlier score buckets
for (lb_i, c_i) in rowHist:
  for (lb_j, c_j) in running:
    if lb_j <  lb_i: concord  += c_i * c_j
    elif lb_j > lb_i: discord += c_i * c_j
    else:             tiedLabel += c_i * c_j

// within-bucket pairs are tied on score
for lb_i != lb_j in rowHist x rowHist (ordered): tiedScore += c_i * c_j
// (within rowHist, lb_i == lb_j pairs go to tiedBoth)

running += rowHist
```

最后输出
$$
\text{XAUC} = \frac{\text{concord} + 0.5 \cdot \text{tiedScore}}{\text{concord} + \text{discord} + \text{tiedScore}}.
$$

### 3.4 AUC vs XAUC 的差别

| 维度 | `Auc` | `XAUC` |
|---|---|---|
| 算法 | Mann-Whitney rank-sum，全局精确 | 桶网格 pair counting，$K{\times}L$ 离散化 |
| 正例定义 | $y_i > 0$（二值化） | 直接用 label 大小排序 |
| 二值 label | = 标准 binary AUC | = `Auc`（label 桶只有 2 个） |
| 连续 label | 二值化后的判别能力 | 真正的连续 concordance |
| score tie 处理 | average rank（精确） | 计入 `tiedScore`，分子加 $\tfrac{1}{2}$ |
| label tie 处理 | 由「正例 / 负例」划分隐含吸收 | 计入 `tiedLabel`，分母排除 |
| 复杂度 | Phase-1 桶内排序 + Phase-2 线性扫描 | 同左，多维护一个 histogram |

两者通常**不同**。`XAUC` 反映模型对相对大小的排序能力，`Auc` 只反映对「是否大于 0」的二分判别能力；对长尾正值分布而言，`XAUC` 通常更严格。

## 4. 参数

预处理脚本 [xauc_auc_preprocess.script](xauc_auc_preprocess.script) 关键参数：

| 参数 | 默认 | 说明 |
|---|---|---|
| `@Grouptime` | `"2026-05-09"` | 日期分区 |
| `@InputPath` | 模板 + `@Grouptime + ".ss"` | 输入 SStream 路径 |
| `@OutputRoot` | `/shares/UDC/RnR/HLLM/hualin/train/scope/outputs/aggregate_xauc/` | 输出目录（注意以 `/` 结尾） |
| `@NumBuckets` | `1000` | 每个 name 的等频桶数；分辨率 0.1% |
| `@SamplingRate` | `1.0` | 一级哈希采样，作用于全管线 |
| `@BoundarySamplingRate` | `0.01` | 边界估计的二级采样（仅 preprocess 使用） |
| `@LargeGroupThreshold` | `100000` | `large_groups.tsv` 的样本数阈值 |
| `@StreamExpiry` | `"60"` | SStream 过期天数 |

主算脚本 [xauc_auc_process.script](xauc_auc_process.script) 关键参数：

| 参数 | 默认 | 说明 |
|---|---|---|
| `@Grouptime` / `@InputPath` / `@OutputRoot` / `@SamplingRate` / `@StreamExpiry` | 同上 | 必须与 preprocess 对齐 |
| `@InputEdgesPath` | `@OutputRoot` | RESOURCE 拉文件的目录 |
| `@InputEdgesBasename` | `"edges_bundle.tsv"` | preprocess 产物 |
| `@InputGroupIdMappingBasename` | `"group_id_mapping.tsv"` | preprocess 产物 |
| `@InputNameIdMappingBasename` | `"name_id_mapping.tsv"` | preprocess 产物 |
| `@NumGroupShards` | `"4"` | 横向切分大组的 shard 数 M，越大并行越高但内存压力越大 |

> Score / Label 的桶数不再用 DECLARE 控制，**直接读 `edges_bundle.tsv` 中每个
> name 的 edges 数组长度**，所以 preprocess 一旦改了 `@NumBuckets`，process 端
> 无需任何改动。

## 5. 运行方式

两步顺序执行，第二步依赖第一步的产物：

1. 在 SCOPE Studio 打开 [xauc_auc_preprocess.script](xauc_auc_preprocess.script)
   设置 `@Grouptime` / `@InputPath` / `@OutputRoot` 后提交，等 job 跑完，确认
   `@OutputRoot` 下出现 `edges_bundle.tsv` / `group_id_mapping.tsv` /
   `name_id_mapping.tsv` 三个文件。
2. 打开 [xauc_auc_process.script](xauc_auc_process.script)，使用与 step 1 **完全
   一致**的 `@Grouptime` / `@InputPath` / `@OutputRoot`，提交。
3. job 跑完后到 `@OutputRoot` 下取 `aggregate_xauc.tsv`（人看）或
   `aggregate_xauc.ss`（下游消费）。

## 6. 如何看「连续值 `>0` 作为正例的 AUC」

打开 `aggregate_xauc.tsv`，按 `LabelName` 过滤到目标连续 label（例如
`MyFutureLeadRevenue`），按 `GroupId` / `ScoreName` 定位行：

- `Auc` 列 = 以 `Label > 0` 为正例的二值化 AUC（rank-sum，精确）。
- `XAUC` 列 = 真正的连续 concordance（pair-counting）。

对二值 label（如 `IsClicked`），两者数值一致。

## 7. 调参建议

- **桶数 `@NumBuckets`**：1000 桶下 XAUC 的离散化误差 << 业务波动，无需调高。
  若 label 是高度长尾的极少离散值（如 `IsClicked` 只有 {0,1}），edges 数组会自然
  退化为 `0,1`，桶数事实上变成 2。
- **`@NumGroupShards`**：大组热点严重时调到 8 / 16；小数据集设为 1 减少 reduce 数。
- **`@BoundarySamplingRate`**：10B 行级输入下 0.01 已经留有充足边界精度。若输入
  小于 1B 行，可调到 0.1 提高边界平滑度。
- **`@SamplingRate`**：仅用于排障 / 快速实验，正式跑保持 1.0。
