"""Shared category vocabulary and the node-to-category mapping.

Single source of truth for:
  - the 16 levels of data and 13 data types, with their definitions
  - which level (and, where relevant, data type) every node belongs to

Run it directly to validate against standards_data.json and the prompt files:
    python -m netrias_client.classify [standards_data.json] [prompt files ...]
By default it checks the packaged file_descriptor_prompt.txt and schema_descriptor_prompt.txt.
It exits with an error if any node in any schema is unmapped, if a node is
mapped twice, or if a prompt's category list differs from this file.

Mapping is by node name. A name used by several schemas (sample, diagnosis,
file, ...) gets one category; this was checked against every schema that
uses each shared name.
"""
import json
from collections import defaultdict
from pathlib import Path

# key: (display name, definition, [node names])
LEVELS = {
    "study_program": ("Study and program",
        "programs, projects, studies, personnel, publications, links", [
        "program", "project", "study", "study_admin", "study_status", "study_funding",
        "study_personnel", "principal_investigator", "investigator", "person",
        "publication", "Publication", "associated_link", "study_country",
        "study_state_province_territory", "human_relevance", "image_collection",
        "data_collection", "Administrative", "m_code_patient_group_profile"]),
    "study_design": ("Study design and enrollment",
        "study arms, cohorts, consent groups, enrollment, study sites", [
        "study_arm", "cohort", "consent_group", "enrollment", "study_site", "registration"]),
    "participant": ("Participant and demographics",
        "the subject of the study and their characteristics", [
        "participant", "case", "Patient", "cancer_patient_profile", "demographic",
        "Demographics", "canine_individual", "m_code_patient_bundle_profile"]),
    "family_exposure": ("Family history and exposures",
        "relatives' cancer history, smoking, alcohol, environmental exposure", [
        "family_history", "FamilyHistory", "family_relationship", "exposure", "Exposure"]),
    "diagnosis": ("Diagnosis, staging and pathology",
        "disease, stage, grade, pathology review, tumor descriptions", [
        "diagnosis", "Diagnosis", "Diagnosis,Specimen", "clinical",
        "primary_cancer_condition_profile", "secondary_cancer_condition_profile",
        "history_of_metastatic_cancer", "tumor_profile", "tumor_size_profile",
        "pathology_detail", "cancer_stage_profile", "cll_binet_stage_profile",
        "cll_rai_stage_profile", "gynecologic_tumor_figo_stage_profile",
        "lymphoma_stage_profile", "melanoma_breslow_depth_stage_profile",
        "melanoma_clark_level_profile", "myeloma_iss_stage_profile",
        "myeloma_riss_stage_profile", "parent_for_t,_n,_and_m_categories",
        "prostate_gleason_grade_group_profile", "tnm_distant_metastases_category_profile",
        "tnm_primary_tumor_category_profile", "tnm_regional_nodes_category_profile",
        "tnm_stage_group_profile"]),
    "treatment": ("Treatment",
        "drugs, radiation, surgery, prior therapy", [
        "treatment", "Therapy", "therapy", "treatment_chemotherapy", "treatment_radiation",
        "treatment_surgery", "treatment_other", "surgery", "radiotherapy", "prior_therapy",
        "prior_surgery", "cancer-related_medication_administration_profile",
        "cancer-related_medication_request_profile",
        "cancer-related_surgical_procedure_profile", "radiotherapy_course_summary_profile",
        "radiotherapy_volume_profile", "Treatment"]),
    "clinical_course": ("Clinical assessments and follow-up",
        "follow-up visits, comorbidities, performance status, physical exams", [
        "follow_up", "FollowUp", "other_clinical_attribute", "medical_history",
        "comorbidities_profile", "ecog_performance_status_profile",
        "karnofsky_performance_status_profile", "physical_exam", "vital_signs",
        "Clinical Observation"]),
    "outcome": ("Outcomes and response",
        "survival, vital status, treatment response, disease status", [
        "survival", "participant_status", "treatment_response",
        "cancer_disease_status_profile", "disease_extent"]),
    "trial_conduct": ("Clinical trial conduct",
        "treatment cycles, scheduled visits, adverse events", [
        "cycle", "visit", "adverse_event"]),
    "clinical_tests": ("Clinical laboratory and molecular test results",
        "lab tests and clinically reported genomic results", [
        "molecular_test", "MolecularTest", "laboratory_test", "genetic_analysis",
        "tumor_marker_test_profile", "genomics_report_profile", "genomic_variant_profile",
        "genomic_region_studied_profile", "Molecular"]),
    "biospecimen": ("Biospecimens",
        "samples, portions, aliquots, analytes, slides", [
        "sample", "specimen", "Biospecimen", "SRRSBiospecimen", "human_specimen_profile",
        "portion", "aliquot", "analyte", "slide", "Specimen"]),
    "model_system": ("Model systems",
        "cell lines and xenograft models", ["cell_line", "pdx"]),
    "assay_meta": ("Assay and experiment metadata",
        "how data was generated, such as libraries, runs, protocols, antibodies", [
        "assay", "next_generation_sequencing_assay", "immune_assay", "cell_based_assay",
        "read_group", "read_group_qc", "protocol", "aliquot_run_metadata",
        "study_run_metadata", "genomic_info", "experiment_metadata", "run_metadata",
        "analysis_metadata", "ExSeqMinimal", "OtherAssay",
        "NanoStringGeoMxDSPROIDCCSegmentAnnotationMetadata",
        "NanoStringGeoMxDSPROIRCCSegmentAnnotationMetadata", "ImagingLevel3Channels"]),
    "pipeline": ("Analysis pipelines",
        "computational workflows that produced derived data", [
        "workflow_metadata", "alignment_cocleaning_workflow", "alignment_workflow",
        "copy_number_liftover_workflow", "copy_number_variation_workflow",
        "expression_analysis_workflow", "genomic_profile_harmonization_workflow",
        "germline_mutation_calling_workflow", "methylation_array_harmonization_workflow",
        "methylation_liftover_workflow", "mirna_expression_workflow",
        "rna_expression_workflow", "somatic_aggregation_workflow",
        "somatic_annotation_workflow", "somatic_copy_number_workflow",
        "somatic_mutation_calling_workflow", "structural_variant_calling_workflow"]),
    "data_file": ("Data files and measurement results",
        "the data files and measured values themselves", []),  # filled from DATA_TYPES below
    "system": ("Data management records",
        "releases, versions, annotations, identifier cross-references", [
        "version", "data_release", "root", "archive", "tag", "annotation", "synonym",
        "center", "tissue_source_site", "biospecimen_source", "data_format",
        "data_subtype", "data_type", "experimental_strategy", "platform"]),
}

# Data-bearing file/result nodes, by measurement type.
# Every node listed here is also given the level "Data files and measurement results".
DATA_TYPES = {
    "dna_seq": ("Sequencing reads and libraries",
        "raw or aligned sequencing reads and their library details", [
        "aligned_reads", "aligned_reads_index", "submitted_aligned_reads",
        "submitted_unaligned_reads", "BulkWESLevel1", "BulkWESLevel2", "ScDNA_seqLevel1",
        "ScDNA_seqLevel2", "sequencing_file"]),
    "variants": ("Variants and mutations",
        "somatic or germline variants, mutation calls, fusions", [
        "simple_somatic_mutation", "annotated_somatic_mutation", "masked_somatic_mutation",
        "aggregated_somatic_mutation", "somatic_mutation_index", "simple_germline_variation",
        "structural_variation", "submitted_genomic_profile", "BulkWESLevel3"]),
    "copy_number": ("Copy number and cytogenomics",
        "copy number changes, karyotypes, cytogenetic findings", [
        "copy_number_auxiliary_file", "copy_number_estimate", "copy_number_segment",
        "filtered_copy_number_segment", "submitted_tangent_copy_number",
        "submitted_genotyping_array", "cytogenomic_file"]),
    "transcriptomic": ("Transcriptomics",
        "RNA or gene expression measurements", [
        "gene_expression", "mirna_expression", "secondary_expression_analysis",
        "BulkRNA_seqLevel1", "BulkRNA_seqLevel2", "BulkRNA_seqLevel3", "ScRNA_seqLevel1",
        "ScRNA_seqLevel2", "ScRNA_seqLevel3", "ScRNA_seqLevel4"]),
    "epigenomic": ("Epigenomics",
        "DNA methylation, chromatin accessibility, chromatin structure", [
        "methylation_beta_value", "masked_methylation_array", "raw_methylation_array",
        "submitted_methylation_beta_value", "methylation_array_file",
        "BulkMethylation_seqLevel1", "BulkMethylation_seqLevel2",
        "BulkMethylation_seqLevel3", "ScmC_seqLevel1", "ScmC_seqLevel2",
        "ScATAC_seqLevel1", "ScATAC_seqLevel2", "ScATAC_seqLevel3", "ScATAC_seqLevel4",
        "HI_C_seqLevel1", "HI_C_seqLevel2", "HI_C_seqLevel3"]),
    "proteomic": ("Proteomics",
        "protein or peptide measurements", [
        "protein_expression", "protein_abundance", "gene_abundance", "gene", "RPPALevel2",
        "RPPALevel3", "RPPALevel4", "MassSpectrometryLevel1", "MassSpectrometryLevel2",
        "MassSpectrometryLevel3", "MassSpectrometryLevel4", "proteomic"]),
    "spatial": ("Spatial omics",
        "molecular measurements tied to locations in tissue", [
        "Slide_seqLevel1", "Slide_seqLevel2", "Slide_seqLevel3",
        "_10xVisiumSpatialTranscriptomics_AuxiliaryFiles",
        "_10xVisiumSpatialTranscriptomics_RNA_seqLevel1",
        "_10xVisiumSpatialTranscriptomics_RNA_seqLevel2",
        "_10xVisiumSpatialTranscriptomics_RNA_seqLevel3",
        "_10xVisiumSpatialTranscriptomics_RNA_seqLevel4",
        "NanoStringGeoMxDSPSpatialTranscriptomicsLevel1",
        "NanoStringGeoMxDSPSpatialTranscriptomicsLevel3"]),
    "path_imaging": ("Pathology and microscopy imaging",
        "slide, microscopy and multiplex tissue images", [
        "slide_image", "pathology_file", "ImagingLevel1", "ImagingLevel2",
        "ImagingLevel3Image", "ImagingLevel3Segmentation", "ImagingLevel4",
        "SRRSImagingLevel2", "ElectronMicroscopyLevel1", "ElectronMicroscopyLevel2",
        "ElectronMicroscopyLevel3", "ElectronMicroscopyLevel4", "MultiplexMicroscopy",
        "NonDICOMpathologyImages"]),
    "radiology": ("Radiology imaging",
        "CT, MR, PET and other medical imaging", [
        "radiology_file", "NonDICOMCTimages", "NonDICOMMRimages", "NonDICOMPETimages",
        "NonDICOMradiologyAllModalities", "image", "Imaging"]),
    "immunoassay": ("Immunoassays and cytometry",
        "antibody-based and cell-based assays", []),  # only via EXTRA_DTYPE below
    "nanomaterial": ("Nanomaterial characterization",
        "composition and properties of nanomaterials", [
        "Characterization", "Composition", "Protocol"]),
    "clinical_docs": ("Clinical and biospecimen documents",
        "clinical reports, pathology reports, supplements", [
        "clinical_supplement", "biospecimen_supplement", "clinical_measure_file",
        "pathology_report"]),
    "generic_file": ("Generic file records",
        "file records with no specific data type", [
        "file", "generic_file", "reference_file", "File"]),
}

# Nodes that keep their own level (they are metadata or clinical results, not
# data files) but still show what kind of data a schema holds.
EXTRA_DTYPE = {
    "read_group": "dna_seq", "read_group_qc": "dna_seq", "genomic_info": "dna_seq",
    "next_generation_sequencing_assay": "dna_seq", "experiment_metadata": "dna_seq",
    "run_metadata": "dna_seq", "analysis_metadata": "dna_seq",
    "protocol": "proteomic", "aliquot_run_metadata": "proteomic",
    "study_run_metadata": "proteomic", "workflow_metadata": "proteomic",
    "ExSeqMinimal": "spatial",
    "NanoStringGeoMxDSPROIDCCSegmentAnnotationMetadata": "spatial",
    "NanoStringGeoMxDSPROIRCCSegmentAnnotationMetadata": "spatial",
    "ImagingLevel3Channels": "path_imaging",
    "immune_assay": "immunoassay", "cell_based_assay": "immunoassay",
    "genetic_analysis": "variants", "genomic_variant_profile": "variants",
    "genomics_report_profile": "variants", "genomic_region_studied_profile": "variants",
    "Molecular": "variants",
}

for _, (_, _, nodes) in DATA_TYPES.items():
    LEVELS["data_file"][2].extend(nodes)


def mappings():
    """node -> level key, node -> data type key. Raises on duplicates."""
    level_of, dtype_of = _invert(LEVELS), _invert(DATA_TYPES)
    for node, key in EXTRA_DTYPE.items():
        _add_extra_type(dtype_of, node, key)
    return level_of, dtype_of


def _invert(categories):
    result = {}
    for key, (_, _, nodes) in categories.items():
        for node in nodes:
            if node in result:
                raise ValueError(f"{node!r} is assigned to two categories")
            result[node] = key
    return result


def _add_extra_type(mapping, node, key):
    if node in mapping:
        raise ValueError(f"{node!r} already has a data type")
    if key not in DATA_TYPES:
        raise ValueError(f"unknown data type {key!r} for {node!r}")
    mapping[node] = key


def build(standards_path="standards_data.json"):
    """Check every node of every schema in standards_data.json is mapped.

    Returns (models, present, level_of, dtype_of, missing, extra):
      present  node name -> set of schemas that use it
      missing  (schema, node) pairs with no level  -- must be empty
      extra    mapped names that no schema uses   -- harmless, reported
    """
    data = json.loads(Path(standards_path).read_text())
    models = {m["data_model_key"]: m for m in data["models"]}
    level_of, dtype_of = mappings()
    present = defaultdict(set)
    for k, m in models.items():
        for n in m["nodes"]:
            present[n].add(k)
    missing = sorted((k, n) for k, m in models.items() for n in m["nodes"] if n not in level_of)
    extra = sorted(set(level_of) - set(present))
    return models, present, level_of, dtype_of, missing, extra


def categories_text():
    """The CATEGORIES list exactly as it appears in the prompt."""
    lines = ["Levels of data"]
    lines += [f"- {name}: {definition}" for name, definition, _ in LEVELS.values()]
    lines += ["", "Data types"]
    lines += [f"- {name}: {definition}" for name, definition, _ in DATA_TYPES.values()]
    return "\n".join(lines)


def _prompt_category_sections(text):  # noqa: C901 - track named sections and their category bullets
    """Compare category names while allowing edited definitions and formatting."""
    sections = {}
    current = None
    for line in text.splitlines():
        label = line.strip().rstrip(':')
        if label in {'Levels of data', 'Data types'}:
            current = label
            sections[current] = []
        elif line.startswith('- ') and current:
            sections[current].append(line[2:].split(':', 1)[0].split(' (', 1)[0].strip())
        elif line.strip():
            current = None
    return sections


def prompt_categories_match(text):
    sections = _prompt_category_sections(text)
    return (sections.get('Levels of data') == [row[0] for row in LEVELS.values()]
            and sections.get('Data types') == [row[0] for row in DATA_TYPES.values()])


def schema_categories_match(text):
    """A schema template may instead copy canonical CONTENTS supplied as data."""
    if 'Levels of data\n' in text or 'Levels of data:\n' in text:
        return prompt_categories_match(text)
    return '{schema_input}' in text and 'CONTENTS' in text


def _validate_prompt_categories(path):
    text = Path(path).read_text()
    check = schema_categories_match if Path(path).name == 'schema_descriptor_prompt.txt' else prompt_categories_match
    if not check(text):
        raise ValueError(f"Category list in {path} differs from classify.py")


def validate(standards_path, prompt_paths=None):
    models, present, level_of, dtype_of, missing, extra = build(standards_path)
    if missing:
        raise ValueError("UNMAPPED: " + ", ".join(f"{key}:{node}" for key, node in missing))
    prompts = prompt_paths or [Path(__file__).with_name(name) for name in
                               ('file_descriptor_prompt.txt', 'schema_descriptor_prompt.txt')]
    for path in prompts:
        _validate_prompt_categories(path)
    return {'schemas': len(models), 'distinct_nodes': len(present), 'unused_mappings': extra}


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('standards', nargs='?', default='examples/data/standards_data.json')
    parser.add_argument('prompts', nargs='*')
    args = parser.parse_args()
    print(json.dumps(validate(args.standards, args.prompts), indent=2))


if __name__ == "__main__":
    main()
