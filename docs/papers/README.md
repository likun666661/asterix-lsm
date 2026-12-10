# AsterixDB / UC Irvine 12-Year Storage Architecture Reading List (2014–2026)

This directory archives open-access PDFs tracing the 12-year evolution of **Apache AsterixDB**'s storage engine — from shared-nothing LSM row stores (2014), through Chen Luo's LSM stability / secondary-index / memory-governance work (2019–2020) and Wail Alkowaileet's schemaless columnar AMAX format (2022), to cloud-native S3 disaggregated storage, NVMe selective column caching, multi-tenancy, and multi-model extensions (2024–2026).

> **Note**: Only officially open-access PDFs (PVLDB Endowment, arXiv, and UC Irvine AsterixDB public archive) are stored in this repository. Closed-access / institutional-portal papers are listed below with their official DOIs and repository links.

---

## Era 1 · 2014–2015: Shared-Nothing LSM Row Store & Multi-Index LSMs

| Year | File | Title & Authors | Venue | Mapping to `asterix-lsm` |
| :---: | :--- | :--- | :--- | :--- |
| **2014** | [2014-alsubaiee-asterixdb-storage.pdf](2014-alsubaiee-asterixdb-storage.pdf) | *Storage Management in AsterixDB* — S. Alsubaiee, A. Behm, V. Borkar, Z. Heilbron, Y.-S. Kim, M. J. Carey, M. Dreseler, C. Li | PVLDB Vol. 7, No. 10 (pp. 841–852) | Foundational LSM lifecycle (B+-Tree, R-Tree, Inverted Index, WAL/recovery) |
| **2014** | [2014-alsubaiee-asterixdb-bdms.pdf](2014-alsubaiee-asterixdb-bdms.pdf) | *AsterixDB: A Scalable, Open Source BDMS* — S. Alsubaiee et al. | PVLDB Vol. 7, No. 14 (pp. 1905–1916) | Overall shared-nothing BDMS architecture |
| **2015** | [2015-alsubaiee-lsm-storage-indexing.pdf](2015-alsubaiee-lsm-storage-indexing.pdf) | *LSM-Based Storage and Indexing: An Old Idea with Timely Benefits* — S. Alsubaiee, M. J. Carey, C. Li | ACM SIGMOD GeoRich 2015 | LSM secondary B+-Tree, spatial R-Tree & inverted index design |

---

## Era 2 · 2019–2020: Chen Luo — Write Stability, Auxiliary Structures & Adaptive Multi-LSM Memory

| Year | File | Title & Authors | Venue | Mapping to `asterix-lsm` |
| :---: | :--- | :--- | :--- | :--- |
| **2019** | [2019-luo-efficient-ingestion-query-lsm.pdf](2019-luo-efficient-ingestion-query-lsm.pdf) | *Efficient Data Ingestion and Query Processing for LSM-Based Storage Systems* — C. Luo, M. J. Carey | PVLDB Vol. 12, No. 5 (pp. 531–543) | **Stage 2 & 2.5–2.6** (`MutableBitmap`, `SideFile`/`Lock` compaction, `PKI`, Range Filters, Batched Point Lookup + Stateful Cursor) |
| **2019** | [2019-luo-performance-stability-lsm.pdf](2019-luo-performance-stability-lsm.pdf) | *On Performance Stability in LSM-based Storage Systems* — C. Luo, M. J. Carey | PVLDB Vol. 13, No. 4 (pp. 449–462) | **Stage 1** (Partitioned Leveling LSM, Theorem 5.1 `NoLimitHardStall` vs. `RateLimiterPacing`, Closed/Open benchmark harness) |
| **2020** | [2020-luo-breaking-down-memory-walls-lsm.pdf](2020-luo-breaking-down-memory-walls-lsm.pdf) | *Breaking Down Memory Walls: Adaptive Memory Management in LSM-based Storage Systems* — C. Luo, M. J. Carey | PVLDB Vol. 14, No. 3 (pp. 241–254) | **Stage 3** (Shared multi-LSM write memory pool, `GhostCache`, white-box online `MemoryTuner`) |
| **2020** | [2020-luo-lsm-storage-techniques-survey.pdf](2020-luo-lsm-storage-techniques-survey.pdf) | *LSM-based Storage Techniques: A Survey* — C. Luo, M. J. Carey | VLDB Journal (2020) / arXiv:1812.07527 | Comprehensive LSM design taxonomy |

---

## Era 3 · 2022: Wail Alkowaileet — Schemaless Dremel Columnar AMAX

| Year | File | Title & Authors | Venue | Mapping to `asterix-lsm` |
| :---: | :--- | :--- | :--- | :--- |
| **2022** | [2022-alkowaileet-columnar-schemaless-lsm.pdf](2022-alkowaileet-columnar-schemaless-lsm.pdf) | *Columnar Formats for Schemaless LSM-based Document Stores* — W. Y. Alkowaileet, M. J. Carey | PVLDB Vol. 15, No. 10 (pp. 2085–2097) | **Stages 6–6.13** (`ASTRSC01–05`, Page Zero, zero-boxing typed vectors, restart-point `KeySeqBlock`, single-stream `AD`, `LazyBatched` skip, megapage packing + `BlockCache` confiscation, `PKI` & Table 3) |

---

## Era 4 · 2024–2026: Cloud-Native S3 Disaggregated Storage, NVMe Caching, Multi-Tenancy & Multi-Model

| Year | File / Link | Title & Authors | Venue | Focus & Future Roadmap |
| :---: | :--- | :--- | :--- | :--- |
| **2025** | [2025-carey-document-database-design.pdf](2025-carey-document-database-design.pdf) | *Towards Principled, Practical Document Database Design* — M. Carey, W. Alkowaileet, N. Digeronimo, P. Gupta, S. Smotra, T. Westmann | PVLDB Vol. 18, No. 12 (pp. 4804–4816) | Principled JSON document schema/storage design |
| **2025** | [2025-al-hubail-cloudy-with-a-chance-of-json.pdf](2025-al-hubail-cloudy-with-a-chance-of-json.pdf) | *Cloudy With a Chance of JSON* — M. Al Hubail, A. Alsuliman, W. Alkowaileet, M. Blow, M. Carey et al. | PVLDB Vol. 18, No. 12 (pp. 4938–4950) | Couchbase Capella Columnar cloud-native JSON analytics on AsterixDB |
| **2026** | [2026-al-hubail-evolution-of-storage-asterixdb.pdf](2026-al-hubail-evolution-of-storage-asterixdb.pdf) | *The Evolution of Storage in Apache AsterixDB* — M. Al Hubail, A. Alsuliman, W. Alkowaileet, M. Blow, M. Carey et al. | PVLDB Vol. 19, No. 12 (pp. 4290–4302) | **Stage 7 implemented**: 12-year retrospective, S3 compute-storage separation, NVMe selective column caching, multi-tenant resource management |
| **2024** | [IEEE DOI](https://doi.org/10.1109/ICDE60146.2024.00238) · [UCI eScholarship](https://escholarship.org/uc/item/10j9t2wt) | *Graphix: "One User's JSON is Another User's Graph"* — G. Galvizo, M. J. Carey | IEEE ICDE 2024 (closed-access PDF; dissertation on eScholarship) | Property graph views (`gSQL++`) & parallel recursion over JSON |
| **2026** | [ACM DOI](https://doi.org/10.1145/3841645.3843269) · [NSF PAR 10712707](https://par.nsf.gov/biblio/10712707) | *Geospatial Support in Apache AsterixDB: Holistic Integration of Spatial and Non-Spatial Data* — A. Eldawy, M. T. Mahin, T. Majumder, A. Sevim, S. C. Shivakumar, V. J. Tsotras, T. Vu, I. Maxon, M. J. Carey | ACM SIGSPATIAL 2026 (closed-access portal) | Native OGC geometry, CRS/SRID, LSM R-trees & distributed spatial joins |

---

## Companion Comparative Architecture & Filter References

| Year | File | Title & Authors | Venue | Relevance to `asterix-lsm` |
| :---: | :--- | :--- | :--- | :--- |
| **2021** | [2021_durner_sigmod_json_tiles_umbra.pdf](2021_durner_sigmod_json_tiles_umbra.pdf) | *JSON Tiles: Fast Analytics on Semi-Structured Data* — D. Durner, V. Leis, T. Neumann | ACM SIGMOD 2021 (pp. 445–458) | Comparative JSON columnar design (TUM Umbra: Tile-local schema-on-read + HyperLogLog/frequency CBO stats vs. AsterixDB AMAX global Dremel/SharedData) |
| **2018** | [2018-zhang-sigmod-surf.pdf](2018-zhang-sigmod-surf.pdf) | *SuRF: Practical Range Query Filtering with Fast Succinct Tries* — H. Zhang, H. Lim, V. Leis, D. G. Andersen, M. Kaminsky, K. Keeton, A. Pavlo | ACM SIGMOD 2018 (Best Paper) | Fast Succinct Trie range filter (~10 bits/key) replacing point-only Bloom filters in LSM engines |
| **2022** | [2022-knorr-zhang-sigmod-proteus.pdf](2022-knorr-zhang-sigmod-proteus.pdf) | *Proteus: A Self-Designing Range Filter* — E. Knorr, B. Lemaire, A. Lim, S. Idreos, M. Mitzenmacher, M. Bender, H. Zhang | ACM SIGMOD 2022 | Workload-adaptive hybrid prefix Bloom + trie range filter design |
| **2023** | [2023-wang-zhang-icde-rencoder.pdf](2023-wang-zhang-icde-rencoder.pdf) | *REncoder: A Space-Time Efficient Range Filter with Local Encoder* — Z. Wang, H. Zhang et al. | IEEE ICDE 2023 | Space-time efficient local-encoder range filter for skewed workloads |
| **2024** | [2024-pandey-zhang-sigmod-beyond-bloom-tutorial.pdf](2024-pandey-zhang-sigmod-beyond-bloom-tutorial.pdf) | *Beyond Bloom: A Tutorial on Future Feature-Rich Filters* — P. Pandey, M. Farach-Colton, N. Dayan, H. Zhang | ACM SIGMOD 2024 Tutorial | Comprehensive taxonomy from Bloom/Cuckoo/Quotient/Ribbon to Range & Adaptive Filters |
| **2024** | [2024-wang-zhang-sigmod-grf-lsm.pdf](2024-wang-zhang-sigmod-grf-lsm.pdf) | *GRF: A Global Range Filter for LSM-Trees with Shape Encoding* — H. Wang, T. Guo, J. Yang, H. Zhang | ACM SIGMOD 2024 | Cross-level global range filter for LSM-Trees eliminating per-SSTable probe amplification |
| **2026** | [2026-zhang-sigmod-aeris-filter.pdf](2026-zhang-sigmod-aeris-filter.pdf) | *Aeris Filter: A Strongly and Monotonically Adaptive Range Filter* — H. Zhang et al. | ACM SIGMOD 2026 | Strongly & monotonically adaptive range filter eliminating repeated false positives |
