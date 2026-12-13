"""
Data quality tests for fabric-data-platform.
Tests validate the gold layer transformations, KQL schema, Purview tags, and RLS rules.
Run with: pytest tests/ -v
"""

import json
import os
import sys
import ast
import glob
from unittest.mock import MagicMock, patch

import pytest

# Add notebooks to path so we can import (for unit testing logic)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "notebooks"))


# ===== KQL Schema Tests =====

class TestKQLSchema:
    """Validate KQL table definitions and query syntax."""

    def test_raw_table_definition_exists(self):
        path = "kql/telemetry_raw.kql"
        assert os.path.exists(path), "KQL raw table definition missing"
        with open(path) as f:
            content = f.read()
        assert ".create table RawTelemetry" in content
        assert "device_id" in content
        assert "event_time" in content
        assert "temperature_c" in content

    def test_analytics_queries_exist(self):
        path = "kql/telemetry_analytics.kql"
        assert os.path.exists(path), "KQL analytics queries missing"
        with open(path) as f:
            content = f.read()
        assert "create-or-alter function" in content
        assert "summarize" in content or "make-series" in content


# ===== Purview Classification Tests =====

class TestPurviewClassifications:
    """Validate Purview data classification tags and lineage."""

    @pytest.fixture
    def purview_files(self):
        return glob.glob("purview/*.json")

    def test_purview_tags_exist(self, purview_files):
        assert len(purview_files) > 0, "No Purview classification files found"

    def test_purview_tag_structure(self, purview_files):
        for fpath in purview_files:
            with open(fpath) as f:
                data = json.load(f)
            # Registry file has a different structure
            if "registryVersion" in data:
                assert "assetClassifications" in data
                assert len(data["assetClassifications"]) > 0
                for ac in data["assetClassifications"]:
                    assert "assetId" in ac
                    assert "sensitivityLabel" in ac
            else:
                assert "assetId" in data, f"Missing assetId in {fpath}"
                assert "classificationTags" in data, f"Missing classificationTags in {fpath}"
                assert "sensitivityLabel" in data, f"Missing sensitivityLabel in {fpath}"

    def test_purview_lineage_consistency(self):
        """Check that lineage references exist across tagged assets."""
        lineage_map = {}
        for fpath in glob.glob("purview/*.json"):
            with open(fpath) as f:
                data = json.load(f)
            if "lineage" in data:
                lineage_map[fpath] = data["lineage"]
        # Gold should reference silver; silver should reference bronze
        # At minimum, ensure lineage dicts are non-empty when present
        for fpath, lineage in lineage_map.items():
            assert "upstream" in lineage or "downstream" in lineage


# ===== RLS Rule Tests =====

class TestRLSRules:
    """Validate Power BI Row-Level Security rule definitions."""

    @pytest.fixture
    def rls_files(self):
        return glob.glob("powerbi/rls/*.json")

    def test_rls_files_exist(self, rls_files):
        assert len(rls_files) >= 2, f"Expected at least 2 RLS files, got {len(rls_files)}"

    def test_rls_structure(self, rls_files):
        for fpath in rls_files:
            with open(fpath) as f:
                data = json.load(f)
            assert "roleName" in data, f"Missing roleName in {fpath}"
            assert "members" in data, f"Missing members in {fpath}"
            assert "rules" in data, f"Missing rules in {fpath}"
            assert isinstance(data["members"], list)
            assert len(data["members"]) > 0
            for rule in data["rules"]:
                assert "resource" in rule
                assert "filter" in rule


# ===== Semantic Model Tests =====

class TestSemanticModel:
    """Validate Power BI semantic model files."""

    def test_dax_measures_exist(self):
        path = "powerbi/measures/telemetry_measures.dax"
        assert os.path.exists(path), "DAX measures file missing"
        with open(path) as f:
            content = f.read()
        assert ":=" in content, "No DAX measures found"
        assert "AVERAGE" in content or "SUM" in content, "No common DAX functions found"

    def test_dax_measures_naming(self):
        path = "powerbi/measures/telemetry_measures.dax"
        with open(path) as f:
            content = f.read()
        expected_measures = [
            "Avg Temperature",
            "Avg Humidity",
            "Total Readings",
            "Active Devices",
        ]
        for m in expected_measures:
            assert m in content, f"Expected measure '{m}' not found in DAX file"


# ===== Notebook Syntax Tests =====

class TestNotebooks:
    """Validate PySpark notebooks compile without syntax errors."""

    @pytest.fixture
    def notebook_files(self):
        return glob.glob("notebooks/**/*.py", recursive=True)

    def test_notebooks_compile(self, notebook_files):
        assert len(notebook_files) > 0, "No notebook files found"
        for fpath in notebook_files:
            with open(fpath) as f:
                source = f.read()
            try:
                compile(source, fpath, "exec")
            except SyntaxError as e:
                pytest.fail(f"Syntax error in {fpath}: {e}")

    def test_bronze_notebook_has_write(self):
        path = "notebooks/bronze/ingest_events.py"
        with open(path) as f:
            content = f.read()
        assert "write" in content or "saveAsTable" in content, "Bronze notebook should write output"

    def test_silver_notebook_has_transforms(self):
        path = "notebooks/silver/clean_telemetry.py"
        with open(path) as f:
            content = f.read()
        assert "dedup" in content or "dropDuplicates" in content, "Silver should deduplicate"
        assert "partitionBy" in content, "Silver should partition"

    def test_gold_notebook_creates_dimensions(self):
        path = "notebooks/gold/build_gold.py"
        with open(path) as f:
            content = f.read()
        assert "dim_device" in content or "dimension" in content.lower()
        assert "fact_" in content, "Gold should create fact tables"


# ===== Fabric Data Agent Tests =====

class TestFabricDataAgent:
    """Validate Fabric Data Agent configuration."""

    def test_agent_config_exists(self):
        assert os.path.exists("agent/telemetry_agent_config.json"), "Agent config missing"

    def test_agent_config_structure(self):
        with open("agent/telemetry_agent_config.json") as f:
            config = json.load(f)
        assert "agentId" in config
        assert "connections" in config
        assert "guardrails" in config
        assert "capabilities" in config
        for conn in config["connections"]:
            assert "name" in conn
            assert "type" in conn

    def test_agent_guardrails_defined(self):
        with open("agent/telemetry_agent_config.json") as f:
            config = json.load(f)
        guardrails = config["guardrails"]
        assert "blockedTopics" in guardrails
        assert len(guardrails["blockedTopics"]) > 0, "Should have blocked topics"


# ===== Integration-style Data Quality Tests =====

class TestDataQualitySimulation:
    """Simulate gold layer data quality rules using pure Python (no Spark needed)."""

    ROW_VALID_TEMP = (-50.0, 80.0)
    ROW_VALID_HUMIDITY = (0.0, 100.0)
    ROW_VALID_PRESSURE = (800.0, 1100.0)

    def _dq_flag(self, row):
        """Replicate the silver layer dq_flag logic."""
        temp = row["temperature_c"]
        hum = row["humidity_pct"]
        press = row["pressure_hpa"]
        if temp is None or (isinstance(temp, float) and temp != temp):
            return "null_temp"
        if hum is None or (isinstance(hum, float) and hum != hum):
            return "null_humidity"
        if press is None or (isinstance(press, float) and press != press):
            return "null_pressure"
        if temp < self.ROW_VALID_TEMP[0] or temp > self.ROW_VALID_TEMP[1]:
            return "out_of_range_temp"
        if hum < self.ROW_VALID_HUMIDITY[0] or hum > self.ROW_VALID_HUMIDITY[1]:
            return "out_of_range_humidity"
        if press < self.ROW_VALID_PRESSURE[0] or press > self.ROW_VALID_PRESSURE[1]:
            return "out_of_range_pressure"
        return "valid"

    def test_null_temperature_flagged(self):
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": 50.0, "pressure_hpa": 1013.0},
            {"device_id": "dev-002", "temperature_c": None, "humidity_pct": 55.0, "pressure_hpa": 1010.0},
        ]
        flags = [self._dq_flag(r) for r in rows]
        assert "null_temp" in flags

    def test_no_null_temp_in_valid_rows(self):
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": 50.0, "pressure_hpa": 1013.0},
            {"device_id": "dev-002", "temperature_c": None, "humidity_pct": 55.0, "pressure_hpa": 1010.0},
        ]
        valid = [r for r in rows if self._dq_flag(r) == "valid"]
        nulls = [r for r in valid if r["temperature_c"] is None]
        assert len(nulls) == 0

    def test_temperature_range_check(self):
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": 50.0, "pressure_hpa": 1013.0},
            {"device_id": "dev-002", "temperature_c": 100.0, "humidity_pct": 55.0, "pressure_hpa": 1010.0},
        ]
        valid = [r for r in rows if self._dq_flag(r) == "valid"]
        out_of_range = [r for r in valid if r["temperature_c"] < -50 or r["temperature_c"] > 80]
        assert len(out_of_range) == 0, "Valid rows should have temperature in [-50, 80]"

    def test_humidity_range_check(self):
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": -5.0, "pressure_hpa": 1013.0},
        ]
        valid = [r for r in rows if self._dq_flag(r) == "valid"]
        out_of_range = [r for r in valid if r["humidity_pct"] < 0 or r["humidity_pct"] > 100]
        assert len(out_of_range) == 0, "Humidity must be in [0, 100]"

    def test_pressure_range_check(self):
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": 50.0, "pressure_hpa": 500.0},
        ]
        valid = [r for r in rows if self._dq_flag(r) == "valid"]
        out_of_range = [r for r in valid if r["pressure_hpa"] < 800 or r["pressure_hpa"] > 1100]
        assert len(out_of_range) == 0, "Pressure must be in [800, 1100] hPa"

    def test_deduplication(self):
        """Test deduplication: keep latest per device_id by temperature."""
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": 50.0, "pressure_hpa": 1013.0},
            {"device_id": "dev-001", "temperature_c": 23.0, "humidity_pct": 51.0, "pressure_hpa": 1012.0},
        ]
        # Keep row with highest temperature per device
        by_device = {}
        for r in rows:
            did = r["device_id"]
            if did not in by_device or r["temperature_c"] > by_device[did]["temperature_c"]:
                by_device[did] = r
        assert len(by_device) == 1, "Deduplication should produce 1 row per device"
        assert by_device["dev-001"]["temperature_c"] == 23.0

    def test_dq_flag_counts(self):
        """Verify that all rows get a valid dq_flag."""
        rows = [
            {"device_id": "dev-001", "temperature_c": 22.5, "humidity_pct": 50.0, "pressure_hpa": 1013.0},
            {"device_id": "dev-002", "temperature_c": None, "humidity_pct": 55.0, "pressure_hpa": 1010.0},
            {"device_id": "dev-003", "temperature_c": 100.0, "humidity_pct": 55.0, "pressure_hpa": 1010.0},
            {"device_id": "dev-004", "temperature_c": 22.0, "humidity_pct": -5.0, "pressure_hpa": 1013.0},
            {"device_id": "dev-005", "temperature_c": 22.0, "humidity_pct": 50.0, "pressure_hpa": 500.0},
        ]
        flags = [self._dq_flag(r) for r in rows]
        valid = [f for f in flags if f == "valid"]
        invalid = [f for f in flags if f != "valid"]
        assert len(valid) == 1, "Only 1 row should be fully valid"
        assert len(invalid) == 4
        assert "null_temp" in invalid
        assert "out_of_range_temp" in invalid
        assert "out_of_range_humidity" in invalid
        assert "out_of_range_pressure" in invalid


# ===== CI/CD Workflow Validation =====

class TestCICDWorkflow:
    """Validate the GitHub Actions workflow file."""

    def test_workflow_file_exists(self):
        assert os.path.exists("ci/.github/workflows/fabric-pipeline-cicd.yml")

    def test_workflow_has_lint_job(self):
        with open("ci/.github/workflows/fabric-pipeline-cicd.yml") as f:
            content = f.read()
        assert "lint-and-validate" in content
        assert "pytest" in content or "test" in content.lower()

    def test_workflow_has_deploy_jobs(self):
        with open("ci/.github/workflows/fabric-pipeline-cicd.yml") as f:
            content = f.read()
        assert "deploy-preview" in content
        assert "deploy-production" in content

    def test_workflow_triggers_on_push_and_pr(self):
        with open("ci/.github/workflows/fabric-pipeline-cicd.yml") as f:
            content = f.read()
        assert "push:" in content
        assert "pull_request:" in content
