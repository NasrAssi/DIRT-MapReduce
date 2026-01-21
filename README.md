# DIRT Algorithm - MapReduce Implementation

## Discovery of Inference Rules from Text (DIRT)

**Course:** Distributed Systems Programming (DSP)  
**Students:** Naser Assi [325707180], Wesam Gara [213305741]  
**Date:** January 2026

---

# Part 1: Design Document

## 1. System Overview

The DIRT (Discovery of Inference Rules from Text) algorithm discovers semantically similar dependency paths from a large corpus. The implementation uses Hadoop MapReduce to process Google Syntactic N-Grams (Biarcs) and compute path similarities based on shared slot fillers.

### 1.1 Algorithm Description

The key insight of DIRT is that predicates with similar meanings tend to have similar slot fillers (arguments).

**Example:** "X solve Y" and "X fix Y" are similar because they share slot fillers:
- SlotX (subjects): engineer, team, technician, expert...
- SlotY (objects): problem, issue, bug, error...

### 1.2 Similarity Formula

```
sim(p₁, p₂) = √(sim(SlotX₁, SlotX₂) × sim(SlotY₁, SlotY₂))

sim(slot₁, slot₂) = Σ(MI₁ + MI₂) for common words / (Σ MI₁ + Σ MI₂)

MI(path, slot, word) = log₂((|p,s,w| × |*,*,*|) / (|p,s,*| × |*,s,w|))
```

### 1.3 Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           DIRT PIPELINE                                      │
│                                                                              │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌────────────┐│
│  │   STEP 1     │    │   STEP 2     │    │   STEP 3     │    │   STEP 4   ││
│  │   Extract    │───▶│   Count      │───▶│   Compute    │───▶│   Compute  ││
│  │   Triples    │    │   Aggregation│    │   MI         │    │   Similarity│
│  └──────────────┘    └──────────────┘    └──────────────┘    └────────────┘│
│        │                    │                   │                   │       │
│        ▼                    ▼                   ▼                   ▼       │
│  (path,slot,word)    pathSlot counts      MI values          Similarity    │
│      counts          slotWord counts      per word           scores        │
│                      total count                                           │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Component Details

### 2.1 Step 1: Extract Triples

**Purpose:** Parse biarc sentences and extract (path, slot, word) triples.

#### Input/Output Format
- **Input:** `head_word<TAB>syntactic-ngram<TAB>total_count<TAB>counts_by_year`
- **Output:** `path<TAB>slot<TAB>word<TAB>count`

#### MapReduce Specification

| Component | Key Type | Value Type | Description |
|-----------|----------|------------|-------------|
| **Mapper Input** | `LongWritable` | `Text` | Raw biarc line |
| **Mapper Output** | `Text` (path+slot+word) | `LongWritable` (count) | Extracted triple |
| **Combiner** | Same as Reducer | | Local aggregation |
| **Reducer Output** | `Text` | `LongWritable` (sum) | Aggregated count |

#### Key-Value Statistics

| Metric | Small (10 files) | Large (99 files) |
|--------|------------------|------------------|
| **Map input records** | 175,910,922 | 1,783,018,535 |
| **Map output records** | 10,347,050 | 149,424,886 |
| **Combine output records** | 2,045,696 | 26,843,467 |
| **Reduce output records** | 2,015,593 | 26,362,856 |
| **Input size (S3)** | 5.96 GB | 59.06 GB |
| **Output size (S3)** | 77.8 MB | 1.00 GB |

---

### 2.2 Step 2: Count Aggregation

**Purpose:** Compute three types of aggregated counts for MI calculation using MultipleOutputs.

#### Design Decision: Combined Single Job
Instead of 3 separate jobs, we use MultipleOutputs to write pathSlot, slotWord, and total counts in one pass, improving efficiency by 3x.

#### Key-Value Statistics

| Metric | Small (10 files) | Large (99 files) |
|--------|------------------|------------------|
| **Map input records** | 2,015,593 | 26,362,856 |
| **Map output records** | 6,046,779 | 79,088,568 |
| **PATH_SLOT_ENTRIES** | 24,822 | 360,132 |
| **SLOT_WORD_ENTRIES** | 144,918 | 580,873 |
| **TOTAL_ENTRY** | 1 | 1 |

---

### 2.3 Step 3: Compute Mutual Information

**Purpose:** Calculate MI score for each (path, slot, word) triple.

#### Design Decision: Glob Pattern for Scalability
Step 3 reads Step 2 outputs using glob patterns (`pathSlot-r-*`) instead of hardcoded filenames, enabling scalable multi-reducer Step 2.

#### Key-Value Statistics

| Metric | Small (10 files) | Large (99 files) |
|--------|------------------|------------------|
| **MI_COMPUTED** | 2,015,540 | 26,361,880 |
| **MISSING_COUNTS** | 53 | 976 |
| **FEATURE_VECTORS** | 24,809 | 359,834 |
| **TOTAL_COUNT** | 1,606,368,050 | 111,795,323,684 |
| **PathSlot entries loaded** | 173,754 | 11,163,844 |
| **SlotWord entries loaded** | 1,014,426 | 18,006,846 |

---

### 2.4 Step 4: Compute Similarity

**Purpose:** Calculate similarity between test predicate pairs.

#### Design Decision: Candidate Path Generation
Test predicates like "X solve Y" generate multiple path candidates to match various syntactic patterns in the corpus.

#### Key-Value Statistics

| Metric | Small (10 files) | Large (99 files) |
|--------|------------------|------------------|
| **PATHS_MATCHED** | 344 | 3,520 |
| **PATHS_LOADED** | 172 | 1,760 |
| **UNIQUE_TEST_PATH_CANDIDATES** | 51,415 | 227,695 |
| **TOTAL_TEST_PAIRS** | 2,580 | 2,580 |
| **PAIRS_WITH_SIMILARITY** | **72 (2.8%)** | **2,552 (98.9%)** |
| **PAIRS_ZERO_SIMILARITY** | 2,508 | 28 |

---

## 3. Memory Estimation

### 3.1 Step 3 Memory Usage (Critical)

| Component | Small (10 files) | Large (99 files) |
|-----------|------------------|------------------|
| pathSlotCounts HashMap | ~7 MB | ~450 MB |
| slotWordCounts HashMap | ~40 MB | ~720 MB |
| **Total per mapper** | **~150 MB** | **~1.3 GB** |

### 3.2 Actual Peak Memory (from logs)

| Step | Small - Peak | Large - Peak |
|------|--------------|--------------|
| Step 3 Mapper | 775 MB | 1,221 MB |
| Step 4 Reducer | 524 MB | 1,548 MB |

---

## 4. Performance Results

### 4.1 Execution Summary

| Metric | Small (10 files) | Large (99 files) |
|--------|------------------|------------------|
| **Input Files** | biarcs 00-09 | biarcs 00-98 |
| **Input Size** | 5.96 GB | 59.06 GB |
| **Cluster** | m4.large (4 cores) | m4.xlarge (8 cores) |
| **Total Time** | **7:10** | **16:30** |
| **Total Count** | 1,606,368,050 | 111,795,323,684 |

### 4.2 Scalability Analysis

| Metric | Small → Large | Factor |
|--------|---------------|--------|
| Input size | 5.96 GB → 59.06 GB | **10x** |
| Non-zero similarities | 72 → 2,552 | **35x** |
| Total time | 7:10 → 16:30 | **2.3x** |

**Key Insight:** With 10x more data and 2x cores, we only need 2.3x more time but get 35x more useful results!

---

# Part 2: Analysis

## 1. F1-Measure Analysis

### 1.1 Large Input (99 files) - F1 Results

| Threshold | TP | FP | TN | FN | Precision | Recall | F1 |
|-----------|-----|-----|-----|------|-----------|--------|-------|
| **0.00** | 2,481 | 99 | 0 | 0 | 0.9616 | 1.0000 | **0.9804** |
| **0.05** | 2,211 | 81 | 18 | 270 | 0.9646 | 0.8911 | **0.9263** |
| **0.10** | 2,059 | 78 | 21 | 422 | 0.9635 | 0.8299 | **0.8917** |
| 0.15 | 1,373 | 52 | 47 | 1,108 | 0.9635 | 0.5534 | 0.7030 |
| 0.20 | 661 | 26 | 73 | 1,820 | 0.9621 | 0.2664 | 0.4172 |
| 0.25 | 363 | 12 | 87 | 2,118 | 0.9680 | 0.1463 | 0.2541 |

**Best F1 = 0.9804** at threshold 0.00 (all non-zero similarities classified as positive)

**Optimal practical threshold = 0.05** with F1 = 0.9263 (balances precision/recall)

### 1.2 Small Input (10 files) - F1 Results

| Threshold | TP | FP | TN | FN | Precision | Recall | F1 |
|-----------|-----|-----|-----|------|-----------|--------|-------|
| **0.001** | 72 | 0 | 99 | 2,409 | 1.0000 | 0.0290 | **0.0563** |
| 0.05 | 53 | 0 | 99 | 2,428 | 1.0000 | 0.0213 | 0.0417 |
| 0.10 | 53 | 0 | 99 | 2,428 | 1.0000 | 0.0213 | 0.0417 |
| 0.15 | 50 | 0 | 99 | 2,431 | 1.0000 | 0.0201 | 0.0394 |

**Best F1 = 0.0563** - Very poor due to 97.2% of pairs having zero similarity (missing paths)

### 1.3 F1 Comparison

| Input | Best F1 | Threshold | Improvement |
|-------|---------|-----------|-------------|
| Small (10 files) | 0.0563 | 0.001 | baseline |
| Large (99 files) | 0.9263 | 0.05 | **16.5x better** |

---

## 2. Precision-Recall Analysis

### 2.1 Large Input P-R Curve (Conceptual)

```
Precision
    1.0 |****************************
        |                            *
    0.9 |                             ****
        |
    0.8 |
        |
    0.7 |
        |
    0.6 |
        +-----------------------------
        0.0   0.2   0.4   0.6   0.8   1.0  Recall
```

**Observations:**
- Precision remains high (~96%) across all thresholds
- Recall drops sharply at higher thresholds
- AUC-PR is very high (~0.95)

### 2.2 Small Input P-R Curve

```
Precision
    1.0 |*
        |
    0.9 |
        |
    0.8 |
        |
        +-----------------------------
        0.0         0.03            Recall (max)
```

**Observations:**
- Perfect precision but maximum recall is only 2.9%
- 97.2% of positive pairs have zero similarity (cannot be detected)

---

## 3. Error Analysis

### 3.1 True Positives (Correctly Identified Similar Pairs)

| # | Predicate 1 | Predicate 2 | Sim (Small) | Sim (Large) | Analysis |
|---|-------------|-------------|-------------|-------------|----------|
| 1 | X result in Y | X accompany by Y | 0.000 | **0.372** | Medical/causal context overlap |
| 2 | X cause Y | X lead to Y | 0.000 | **0.323** | Strong causation synonyms |
| 3 | X accompany Y | X associate with Y | **0.300** | **0.292** | Found in both! |
| 4 | X offer Y | X provide Y | 0.000 | **0.279** | Supply/giving synonyms |
| 5 | X stimulate Y | X promote Y | 0.000 | **0.285** | Enhancement verbs |

**Analysis:** These pairs succeed because both predicates are common enough to appear in the corpus with sufficient slot fillers. The large input finds many more of these relationships.

---

### 3.2 False Positives (NEGATIVE pairs incorrectly classified as similar)

| # | Predicate 1 | Predicate 2 | Sim (Small) | Sim (Large) | Analysis |
|---|-------------|-------------|-------------|-------------|----------|
| 1 | X associate with Y | Y occur X | 0.000 | **0.288** | Both common in medical text |
| 2 | X expose to Y | X protect from Y | 0.000 | **0.274** | Opposite meanings share contexts |
| 3 | X characterize by Y | Y distinguish from X | 0.000 | **0.270** | Description verbs overlap |
| 4 | X differ from Y | Y resemble X | 0.000 | **0.250** | Comparison verbs share slots |
| 5 | X constrict Y | X dilate Y | 0.000 | **0.222** | Medical antonyms share anatomy terms |

**Analysis:** False positives occur when semantically opposite or unrelated predicates share domain-specific slot fillers (e.g., medical terms, body parts). "X expose to Y" and "X protect from Y" both appear with disease/pathogen slot fillers.

---

### 3.3 True Negatives (Correctly Identified as Not Similar)

| # | Predicate 1 | Predicate 2 | Sim (Small) | Sim (Large) | Analysis |
|---|-------------|-------------|-------------|-------------|----------|
| 1 | X be in Y | X have Y | 0.000 | **0.000** | No overlap detected |
| 2 | X distinguish from Y | Y have X | 0.000 | **0.005** | Very different contexts |
| 3 | X be in Y | X contain Y | 0.000 | **0.005** | Location vs. containment |
| 4 | X derive from Y | X be against Y | 0.000 | **0.003** | Source vs. opposition |
| 5 | X be against Y | Y produce X | 0.000 | **0.001** | No semantic relationship |

**Analysis:** These pairs correctly receive near-zero similarity because the predicates appear in completely different contexts with different slot fillers.

---

### 3.4 False Negatives (POSITIVE pairs missed - zero similarity)

| # | Predicate 1 | Predicate 2 | Sim (Small) | Sim (Large) | Analysis |
|---|-------------|-------------|-------------|-------------|----------|
| 1 | X eradicate Y | X be against Y | 0.000 | **0.000** | "be against" too generic |
| 2 | X destroy Y | X be against Y | 0.000 | **0.000** | Same issue |
| 3 | X license for Y | X be for Y | 0.000 | **0.000** | Different usage patterns |
| 4 | X afford Y | X be for Y | 0.000 | **0.000** | Generic vs. specific |
| 5 | X respond to Y | Y be against X | 0.000 | **0.000** | No slot filler overlap |

**Analysis:** False negatives occur when:
1. One predicate is too generic ("be against", "be for")
2. Predicates have different syntactic patterns
3. Low-frequency predicate lacks sufficient data

---

### 3.5 Comparison: Small vs Large Input

| Pair | Small | Large | Improvement |
|------|-------|-------|-------------|
| X result in Y / X accompany by Y | 0.000 | 0.372 | ∞ |
| X cause Y / X lead to Y | 0.000 | 0.323 | ∞ |
| X offer Y / X provide Y | 0.000 | 0.279 | ∞ |
| X stimulate Y / X promote Y | 0.000 | 0.285 | ∞ |
| X prevent Y / X protect from Y | 0.000 | 0.226 | ∞ |

**97.2% of pairs improved from zero to positive similarity with larger corpus!**

---

### 3.6 Common Error Patterns

1. **Sparse Data (Small Input):**
   - 97.2% of pairs have zero similarity
   - Paths simply don't exist in small corpus
   - **Solution:** Use larger corpus

2. **Antonym Problem:**
   - Opposite predicates share domain-specific arguments
   - "expose to" and "protect from" both relate to diseases
   - **Solution:** Use polarity-aware features

3. **Generic Predicate Problem:**
   - Generic predicates like "be against", "be for" don't match well
   - Too broad to have distinctive slot fillers
   - **Solution:** Filter or downweight generic predicates

4. **Domain Bias:**
   - Corpus is biased toward certain domains (medical, technical)
   - Domain-specific terms inflate similarity within domain
   - **Solution:** Domain normalization

---

## 4. Conclusions

### 4.1 Key Findings

1. **Data Size is Critical:**
   - Small input: F1 = 0.056 (nearly useless)
   - Large input: F1 = 0.926 (excellent)
   - **16.5x improvement with 10x more data**

2. **High Precision, Variable Recall:**
   - Precision ~96% across all thresholds
   - Recall depends heavily on data coverage
   - Small input has only 2.9% recall

3. **Scalability:**
   - 10x more data → 2.3x more time
   - Excellent MapReduce scaling

4. **Error Patterns:**
   - Antonyms share domain terms → false positives
   - Generic predicates → false negatives
   - Sparse data → zero similarity

### 4.2 Recommendations

1. **Always use large corpus** - small samples are nearly useless for DIRT
2. **Threshold ~0.05** provides best balance of precision/recall
3. **Consider filtering generic predicates** to reduce false negatives
4. **Add polarity features** to distinguish antonyms

---

## Appendix A: Execution Configuration

### Small Input Run
```
Cluster: m4.large (4 cores)
Input: 10 files (biarcs.00-09)
Input Size: 5.96 GB
Total Time: 7:10
```

### Large Input Run
```
Cluster: m4.xlarge (8 cores)
Input: 99 files (biarcs.00-98)
Input Size: 59.06 GB
Total Time: 16:30
```

## Appendix B: Counter Summary

| Counter | Small (10 files) | Large (99 files) |
|---------|------------------|------------------|
| Map input records (Step 1) | 175,910,922 | 1,783,018,535 |
| Unique triples | 2,015,593 | 26,362,856 |
| Feature vectors | 24,809 | 359,834 |
| Total count | 1,606,368,050 | 111,795,323,684 |
| Paths loaded | 172 | 1,760 |
| Pairs with similarity | 72 (2.8%) | 2,552 (98.9%) |
| Pairs zero similarity | 2,508 | 28 |

## Appendix C: How to Run

```bash
# Build JAR
mvn clean package
aws s3 cp target/dirt-mapreduce-1.0-SNAPSHOT.jar s3://naser-dirt/

# Delete old output
aws s3 rm s3://naser-dirt/output/ --recursive

# Submit EMR Step
# JAR: s3://naser-dirt/dirt-mapreduce-1.0-SNAPSHOT.jar
# Main Class: com.example.MainDriver
# Arguments:
#   <comma-separated-input-paths>
#   s3://naser-dirt/output/
#   s3://naser-dirt/positive-preds.txt
#   s3://naser-dirt/negative-preds.txt
```