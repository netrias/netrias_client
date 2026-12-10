"""Ask GPT for per-schema ranks and confidence in two anonymous input orders."""
import json
import random
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from ._profile_contract import validate_profile
from ._ranker_validation import validate

PROMPT_PATH = Path(__file__).with_name("ranker_prompt.txt")
PROMPT_VERSION = "7.0.0"
# ---------- formatting ----------

def _file_block(fd):
    """The file descriptor without evidence columns: the ranker needs what
    the file contains, not which column says so."""
    return json.dumps({
        "contents": {
            "levels": [x["category"] for x in fd["contents"]["levels"]],
            "data_types": [x["category"] for x in fd["contents"]["data_types"]],
        },
        "concepts": [x["concept"] for x in fd["specific_concepts"]],
        "other": [x["description"] for x in fd["other"]],
        "summary": fd["summary"],
    }, separators=(',', ':'), ensure_ascii=False)


def _schema_block(label, sd):
    return f"{label}\n" + json.dumps({
        "contents": sd["contents"],
        "concepts": sd["distinctive_concepts"],
        "summary": sd["summary"],
    }, separators=(',', ':'), ensure_ascii=False)


def build_prompt(file_desc, schema_descs, seed):
    """Returns (prompt, label_to_schema). Schema names never enter the prompt."""
    names = sorted(schema_descs)
    random.Random(seed).shuffle(names)
    labels = {f"S{i}": name for i, name in enumerate(names, 1)}
    return _render_prompt(file_desc, schema_descs, labels), labels


def _render_prompt(file_desc, schema_descs, labels):
    template = PROMPT_PATH.read_text()
    slots = ['{schema_count}', '{file_description}', '{schema_descriptions}']
    if any(slot not in template for slot in slots):
        raise ValueError('Ranker prompt must contain all three supplied placeholders')
    replacements = {'schema_count': str(len(labels)), 'file_description': _file_block(file_desc),
                    'schema_descriptions': '\n\n'.join(_schema_block(label, schema_descs[name]) for label, name in labels.items())}
    return re.sub(r'\{(schema_count|file_description|schema_descriptions)\}',
                  lambda match: replacements[match.group(1)], template)



def build_orders(file_desc, schema_descs, seeds=(1, 2)):
    if not schema_descs or len(seeds) != 2:
        raise ValueError('Provide schema candidates and exactly two seeds')
    validate_profile(file_desc, 'input')
    for descriptor in schema_descs.values():
        validate_profile(descriptor, 'schema')
    plans = [build_prompt(file_desc, schema_descs, seed) for seed in seeds]
    if len(schema_descs) > 1 and plans[0][1] == plans[1][1]:
        names = list(plans[1][1].values())
        labels = {f'S{i}': name for i, name in enumerate(names[1:] + names[:1], 1)}
        plans[1] = (_render_prompt(file_desc, schema_descs, labels), labels)
    return plans



# ---------- response schema and execution ----------

def response_format(labels):
    item = {
        'type': 'object',
        'properties': {'rank': {'type': 'integer', 'minimum': 1, 'maximum': len(labels)},
                       'confidence': {'type': 'number', 'minimum': 0, 'maximum': 1}},
        'required': ['rank', 'confidence'], 'additionalProperties': False,
    }
    schema = {'type': 'object', 'properties': {
        'assessments': {'type': 'object', 'properties': dict.fromkeys(labels, item),
                        'required': list(labels), 'additionalProperties': False}},
        'required': ['assessments'], 'additionalProperties': False}
    return {'type': 'json_schema', 'json_schema': {'name': 'schema_ranking', 'strict': True, 'schema': schema}}


def _run_once(file_desc, schema_descs, call_model, plan, retries=1):
    prompt, labels = plan
    contract = response_format(labels)
    feedback = ''
    for _ in range(retries + 1):
        out = call_model(prompt + feedback, contract)
        problems = validate(out, labels)
        if not problems:
            rows = [{'schema': labels[label], **entry} for label, entry in out['assessments'].items()]
            return {'ranking': sorted(rows, key=lambda row: row['rank']), 'label_to_schema': labels}
        feedback = ('\n\nVALIDATION CORRECTION\nThe previous response was rejected. Return every model key once, '
                    'with unique integer ranks from 1 to the model count and confidence from 0 to 1.\n'
                    + json.dumps(problems, ensure_ascii=False))
    raise ValueError(f'ranker output failed validation: {problems}')


def rank(file_desc, schema_descs, call_model, seeds=(1, 2), retries=1, *, parallel=False):
    """Return model-provided ranks/confidence; agreement does not establish correctness."""
    if retries < 0:
        raise ValueError('Validation retries must be nonnegative')
    plans = build_orders(file_desc, schema_descs, seeds)
    runs = _run_orders(file_desc, schema_descs, call_model, plans, retries, parallel)
    tops = [run['ranking'][0]['schema'] for run in runs]
    return {'agreement': {'same_top': len(set(tops)) == 1, 'top_per_run': tops}, 'runs': runs,
            'confidence_meaning': 'model_reported_fit_strength_0_to_1_not_calibrated_probability'}


def _run_orders(file_desc, schema_descs, call_model, plans, retries, parallel):
    if not parallel:
        return [_run_once(file_desc, schema_descs, call_model, plan, retries) for plan in plans]
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix='schema-ranker') as pool:
        futures = [pool.submit(_run_once, file_desc, schema_descs, call_model, plan, retries) for plan in plans]
        return [future.result() for future in futures]
