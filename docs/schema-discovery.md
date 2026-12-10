# Sections-based Approach

## Idea

Generate structured descriptors using a shared set of sections and standardized vocabulary, making the i/p file and schema profiles directly comparable.

## Descriptor generation

- Organize supported information into consistent categories (shared vocabulary) for both generators.

The shared vocabulary has 16 levels of data and 13 data types:

| Levels of data | Data types |
| :--- | :--- |
| Study and program | Sequencing reads and libraries |
| Study design and enrollment | Variants and mutations |
| Participant and demographics | Copy number and cytogenomics |
| Family history and exposures | Transcriptomics |
| Diagnosis, staging and pathology | Epigenomics |
| Treatment | Proteomics |
| Clinical assessments and follow-up | Spatial omics |
| Outcomes and response | Pathology and microscopy imaging |
| Clinical trial conduct | Radiology imaging |
| Clinical laboratory and molecular test results | Immunoassays and cytometry |
| Biospecimens | Nanomaterial characterization |
| Model systems | Clinical and biospecimen documents |
| Assay and experiment metadata | Generic file records |
| Analysis pipelines | |
| Data files and measurement results | |
| Data management records | |

- Capture the i/p file’s **specific biomedical concepts** and each schema’s **distinctive concepts**, grounded in the supplied metadata.

Different blocks in each prompt:

| I/p file | Schema |
| :--- | :--- |
| Levels of data | Levels of data |
| Data types | Data types |
| Other — columns outside the categories | — |
| Specific concepts | Distinctive concepts |
| Summary | Summary |

- **Specific concepts (i/p file):** Up to 20 biomedical, assay, or repository/manifest phrases inferred from column headers and sample values, each citing supporting i/p cols.
- **Distinctive concepts (schema):** Up to 20 context-qualified phrases summarizing properties whose **normalized `cde_key` occurs in only one schema** across the catalog. The model receives the CDE’s node context, descriptions, and up to six example values.
- Assign each i/p col to one primary category to prevent duplicate assignments.
- Generate schema descriptors once and cache them; generate an i/p descriptor for each new file.

## Maintenance and known gaps

- Categories and node-to-category mappings in `src/netrias_client/classify.py` need to be reviewed and updated when schemas change. Keep the shared vocabulary in the descriptor prompts synchronized, then regenerate affected schema descriptors with `--force`.
- Node descriptions are missing for some schemas or nodes. Generation falls back to node names and available property metadata, which may provide less context.

## Output writes

- Descriptor JSON, ranking CSV, and PV overlap output files use atomic replacement: a complete temporary file is flushed before replacing its destination. A failed write leaves the existing destination intact.
- Ranking read/append/retain operations use a stable lock outside `output/`, so concurrent updates preserve the latest four complete runs and their confidence scores.
- Atomicity applies to each output file. A multi-schema batch or the collection of PV overlap reports is not a single transaction.

## Comparison

- Compare category coverage and the i/p file’s specific concepts against each schema’s distinctive concepts.
- Consider supported coverage gaps without treating missing information as proof of exclusion.
- Replace schema names with anonymous labels **S1–S14** and compare two shuffled candidate orders.
- Return only **rank and confidence** for every schema, then validate the results in Python.

## Final ranking comparison across 4 runs (GPT-5 mini vs GPT-6 Astra)

I/P file from GDC schema:

| Metric | GPT-5 mini | GPT-6 Astra |
| :--- | :--- | :--- |
| GDC Top-1 | 61.4% | **84.1%** |
| GDC Top-2 | 86.4% | **100%** |
| GDC Top-3 | 90.9% | **100%** |
| Files with the same #1 across four runs | 5/11 | **10/11** |

GPT-6 had better accuracy and also more consistent results

I/P file from GC schema:

| Metric | GPT-5 mini | GPT-6 Astra |
| :--- | :--- | :--- |
| GC Top-1 | 0/4 (0%) | 0/4 (0%) |
| GC Top-2 | 1/4 (25%) | 2/4 (50%) |
| GC Top-3 | 3/4 (75%) | 4/4 (100%) |

## Final conclusion

For files whose headers already follow a schema, plain column-name overlap is far more reliable than any descriptor, and it costs nothing. Descriptors only add value when the headers are researcher-invented and match nothing. So we can have two stages for schema mapping:

1. **Column-name overlap first**, in code. If one schema clearly leads, accept it.
2. **Descriptors only when overlap is weak or tied**, which is the case for raw, messy researcher files.
