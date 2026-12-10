"""CLI options for the input workflow and the example-only schema batch loop."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from .descriptor_generation import DEFAULT_DESCRIPTOR_MODEL
from .descriptor_workflows import GenerationOptions, generate_input_descriptor


def _parser(description: str, *, schema: bool) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    output_flag = '--output' if schema else '--directory'
    parser.add_argument(output_flag, type=Path, default=Path('examples/output/schema_discovery'))
    parser.add_argument('--model', default=DEFAULT_DESCRIPTOR_MODEL)
    efforts = ['minimal', 'low', 'medium', 'high'] if schema else ['low', 'medium', 'high']
    parser.add_argument('--reasoning-effort', choices=efforts, default='low')
    parser.add_argument('--max-new-tokens', type=int, default=8192 if schema else 4096)
    parser.add_argument('--prompts-only', action='store_true')
    return parser


def schema_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = _parser('Audit local model YAMLs and generate/cache schema descriptors.', schema=True)
    parser.add_argument('--data', type=Path, default=Path('examples/data'))
    parser.add_argument('--standards', type=Path, default=Path('examples/data/standards_data.json'))
    parser.add_argument('--allow-version-mismatch', action='store_true')
    parser.add_argument('--audit-only', action='store_true')
    parser.add_argument('--force', action='store_true', help='Regenerate cached schema/version descriptors')
    parser.add_argument('--schema-key', action='append', help='Generate selected schemas; uniqueness uses the full catalog')
    return parser.parse_args(argv)


def generation_options(args: argparse.Namespace, output: Path) -> GenerationOptions:
    return GenerationOptions(output=output, model=args.model, reasoning_effort=args.reasoning_effort,
                             max_new_tokens=args.max_new_tokens, prompts_only=args.prompts_only,
                             force=getattr(args, 'force', False))


def input_main(argv: list[str] | None = None) -> None:
    parser = _parser('Generate an input-file descriptor.', schema=False)
    parser.add_argument('--input', type=Path, default=Path('examples/data/sampled_cds_single_sheet.csv'))
    args = parser.parse_args(argv)
    result = generate_input_descriptor(args.input, generation_options(args, args.directory))
    print(json.dumps(result['messages'], indent=2) if args.prompts_only else result['descriptor_path'])
