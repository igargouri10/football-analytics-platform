"""Offline smoke tests: no Airflow, Snowflake, S3 or OpenAI access needed."""
import copy

from llm_tests import merge_generated_tests as m


def test_modules_import():
    import experiments.runtime_logger  # noqa: F401
    import llm_tests.prompts  # noqa: F401


def test_merge_column_tests_adds_only_new_tests():
    base = {"name": "match_id", "tests": ["not_null"]}
    gen = {"name": "match_id", "tests": ["not_null", "unique"]}
    merged = m.merge_column_tests(copy.deepcopy(base), gen)
    assert merged["tests"] == ["not_null", "unique"]


def test_merge_model_appends_new_columns_after_existing():
    base = {"columns": [{"name": "a", "tests": ["not_null"]}]}
    gen = {"columns": [{"name": "b", "tests": ["unique"]}, {"name": "a", "tests": ["unique"]}]}
    out = m.merge_model(copy.deepcopy(base), gen)
    assert [c["name"] for c in out["columns"]] == ["a", "b"]
    assert out["columns"][0]["tests"] == ["not_null", "unique"]
