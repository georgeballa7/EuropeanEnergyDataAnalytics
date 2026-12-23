"""Observation-level preservation checks and descriptive monthly coverage.

Calendar gaps alone are not ingestion failures: only received source rows form
an enforceable availability contract. No missing observations are imputed.
"""

import pandas as pd

from src.transformation.clean_energy_data import DATASET_NUMERIC_COLUMNS, CORE_DATASETS

BUSINESS_KEYS = {
    "generation": ["entity_code", "date", "series"],
    "demand": ["entity_code", "date"],
    "emissions": ["entity_code", "date", "series"],
    "carbon_intensity": ["entity_code", "date"],
    "capacity": ["entity_code", "date", "series"],
}


def assert_observations_preserved(source, target, dataset):
    """Check every latest received key and measure, including corrections.

    Source may contain overlapping raw Bronze batches; their chronological
    order decides the latest value. Only the documented pre-2010 core scope
    exclusion is allowed. Target duplicates fail rather than masking loss.
    """
    keys = BUSINESS_KEYS[dataset]
    measures = DATASET_NUMERIC_COLUMNS[dataset]
    expected = source[keys + measures].copy()
    actual = target[keys + measures].copy()
    for frame in (expected, actual):
        frame["date"] = pd.to_datetime(frame["date"], utc=True).dt.tz_localize(None)
        if frame[keys].isna().any().any():
            raise ValueError(f"Coverage has null business keys: {dataset}")
        for column in measures:
            frame[column] = pd.to_numeric(frame[column], errors="raise")
    if dataset in CORE_DATASETS:
        expected = expected[expected["date"] >= pd.Timestamp("2010-01-01")]
    expected = expected.drop_duplicates(keys, keep="last").set_index(keys)
    if actual.duplicated(keys).any():
        raise ValueError(f"Coverage has duplicate target keys: {dataset}")
    actual = actual.set_index(keys)
    missing = expected.index.difference(actual.index)
    if len(missing):
        raise ValueError(f"Source-available observations missing from {dataset}: {len(missing)}")
    received = actual.reindex(expected.index)
    equal = (expected.eq(received) | (expected.isna() & received.isna())).fillna(False)
    if not equal.all().all():
        raise ValueError(f"Source-observation values differ in {dataset}: {int((~equal).any(axis=1).sum())}")
    return len(expected)


def describe_coverage(frame, dataset, countries):
    """Report observed gaps/tails per country and series, without inventing scope.

    The latest dataset month is only a comparison point, not a promise that all
    countries/technologies should have observations up to that month.
    """
    data = frame.copy()
    data["month"] = pd.to_datetime(data["date"]).dt.to_period("M")
    latest = data["month"].max()
    group_keys = [key for key in BUSINESS_KEYS[dataset] if key != "date"]
    series = []
    for key, group in data.groupby(group_keys, dropna=False):
        key = key if isinstance(key, tuple) else (key,)
        months = set(group["month"])
        first, last = min(months), max(months)
        series.append({
            **dict(zip(group_keys, key)),
            "first_month": str(first), "last_month": str(last),
            "observed_months": len(months),
            "internal_unobserved_months": [str(m) for m in pd.period_range(first, last, freq="M") if m not in months],
            "months_behind_dataset": latest.ordinal - last.ordinal,
        })
    return {
        "dataset": dataset,
        "latest_observed_month": str(latest),
        "countries_without_observations": sorted(set(countries) - set(data["entity_code"])),
        "country_counts_by_month": {
            str(month): int(group["entity_code"].nunique())
            for month, group in data.groupby("month")
        },
        "series": series,
        "interpretation": "Unobserved months/tails require source verification; they are not confirmed source omissions or zero values.",
    }
