from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any


SampleIdentity = tuple[str, str, str]


@dataclass(frozen=True)
class ReferenceSample:
    identity: SampleIdentity
    sample_id: str
    data: dict[str, Any]


def sample_identity(row: dict[str, Any]) -> SampleIdentity:
    return (
        str(row["dataset_name"]),
        str(row["dataset_version"]),
        str(row["external_key"]),
    )


def select_contract_data(
    data: dict[str, Any],
    *,
    required_datatypes: list[str],
    optional_datatypes: list[str],
    field_name: str,
) -> dict[str, Any]:
    missing = [
        data_type for data_type in required_datatypes if data_type not in data
    ]
    if missing:
        raise ValueError(
            f"{field_name} is missing required data types: {', '.join(missing)}"
        )
    declared = list(dict.fromkeys(required_datatypes + optional_datatypes))
    return {
        data_type: data[data_type]
        for data_type in declared
        if data_type in data
    }


def reference_inputs(
    references: Iterable[ReferenceSample],
    *,
    primary_identity: SampleIdentity,
    primary_key: str,
    required: list[str],
    optional: list[str],
) -> dict[str, dict[str, Any]]:
    """Build the references role for one runner request."""
    samples: dict[tuple[SampleIdentity, str], dict[str, Any]] = {}
    for ref in references:
        if ref.identity == primary_identity:
            continue
        key = ref.sample_id.strip()
        if not key:
            raise ValueError(f"reference sample {ref.identity!r} has no sample key")
        data = select_contract_data(
            ref.data, required_datatypes=required, optional_datatypes=optional,
            field_name=f"reference sample {ref.identity[2]!r}",
        )
        identity = (ref.identity, key)
        if identity in samples and samples[identity] != data:
            raise ValueError(f"reference sample {identity!r} has conflicting inputs")
        samples[identity] = data

    counts = Counter(key for _, key in samples)
    counts[primary_key] += 1
    keys = {identity: identity[1] for identity in samples if counts[identity[1]] == 1}
    used = {primary_key, *keys.values()}
    # Sort ambiguous identities so reversing the selection gives each sample the same key.
    for identity in sorted(samples.keys() - keys.keys()):
        (dataset, version, path), _ = identity
        base = f"{dataset}@{version}/{path}"
        key = base
        suffix = 2
        while key in used:
            key = f"{base}#{suffix}"
            suffix += 1
        keys[identity] = key
        used.add(key)
    return {keys[identity]: data for identity, data in samples.items()}
