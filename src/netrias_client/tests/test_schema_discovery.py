"""Input-file preparation for descriptor generation."""
from pathlib import Path

import pytest

from netrias_client.schema_discovery import build_input_descriptor


def test_input_duplicate_headers_blanks_and_representative_values(tmp_path: Path) -> None:
    path = tmp_path / "input.csv"
    path.write_text("age,age,empty\n2,cisplatin,\n3,other,\n2,cisplatin,\n,unknown,\n")
    descriptor = build_input_descriptor(path, sample_limit=1)
    assert descriptor.row_count == 4
    assert descriptor.filename == "input.csv"
    assert descriptor.columns[1].sample_value_counts == (2,)
    assert descriptor.columns[0].key != descriptor.columns[1].key
    assert descriptor.columns[0].data_type == "int"
    assert descriptor.columns[0].missing_count == 1
    assert descriptor.columns[1].distinct_count == 3
    assert descriptor.columns[1].sample_values == ("cisplatin",)
    assert descriptor.columns[2].data_type == "string"
    with pytest.raises(ValueError, match="positive"):
        build_input_descriptor(path, sample_limit=0)



@pytest.mark.parametrize("values,expected", [
    (["1", "-2"], "int"), (["1", "2.5"], "float"),
    (["2026-01-01", "2026-02-02T10:30:00Z"], "date"),
    (["2026-02-30"], "string"), (["01/02/2026"], "string"),
    (["1", "not numeric"], "string"), ([], "string"),
])
def test_input_type_inference(values: list[str], expected: str) -> None:
    from netrias_client.schema_discovery import infer_input_type

    assert infer_input_type(values) == expected

