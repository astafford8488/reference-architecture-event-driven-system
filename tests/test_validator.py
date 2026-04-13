"""
Tests for workers/validator.py — validation worker (Stage 3).

Verifies type-specific business rule validation for invoices, contracts,
receipts, and reports. Ensures valid documents pass, invalid documents
fail with correct error messages, and multiple errors are collected.
"""

from __future__ import annotations

import pytest

from workers.validator import ValidationWorker, _is_valid_date, _is_numeric


# ---------------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------------

class TestIsValidDate:
    """Verify the _is_valid_date helper."""

    def test_valid_date(self):
        assert _is_valid_date("2024-11-15") is True

    def test_invalid_format(self):
        assert _is_valid_date("11-15-2024") is False

    def test_invalid_date_values(self):
        assert _is_valid_date("2024-13-01") is False  # Month 13

    def test_non_date_string(self):
        assert _is_valid_date("not-a-date") is False

    def test_empty_string(self):
        assert _is_valid_date("") is False

    def test_partial_date(self):
        assert _is_valid_date("2024-01") is False


class TestIsNumeric:
    """Verify the _is_numeric helper."""

    def test_integer(self):
        assert _is_numeric(42) is True

    def test_float(self):
        assert _is_numeric(3.14) is True

    def test_numeric_string(self):
        assert _is_numeric("100.50") is True

    def test_non_numeric_string(self):
        assert _is_numeric("abc") is False

    def test_none(self):
        assert _is_numeric(None) is False


# ---------------------------------------------------------------------------
# Invoice Validation
# ---------------------------------------------------------------------------

class TestInvoiceValidation:
    """Verify invoice-specific validation rules."""

    def test_valid_invoice_passes(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme Corp",
            "amount": 4250.00,
            "total": 4590.00,
            "date": "2024-11-15",
        }
        errors = ValidationWorker._validate_invoice(data)
        assert errors == []

    def test_missing_invoice_number(self):
        data = {
            "vendor": "Acme Corp",
            "amount": 100.0,
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "invoice_number is required" in errors

    def test_missing_vendor(self):
        data = {
            "invoice_number": "INV-001",
            "amount": 100.0,
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "vendor is required" in errors

    def test_negative_amount(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": -50.0,
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "amount must be greater than zero" in errors

    def test_zero_amount(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": 0,
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "amount must be greater than zero" in errors

    def test_missing_amount(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "amount is required" in errors

    def test_non_numeric_amount(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": "not-a-number",
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "amount must be numeric" in errors

    def test_negative_total(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": 100.0,
            "total": -10.0,
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "total must be greater than zero" in errors

    def test_invalid_date_format(self):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": 100.0,
            "date": "15/11/2024",
        }
        errors = ValidationWorker._validate_invoice(data)
        assert "date is not a valid ISO-8601 date" in errors

    def test_multiple_errors_collected(self):
        # Missing invoice_number, missing vendor, missing amount
        data = {}
        errors = ValidationWorker._validate_invoice(data)
        assert len(errors) >= 3
        assert "invoice_number is required" in errors
        assert "vendor is required" in errors
        assert "amount is required" in errors


# ---------------------------------------------------------------------------
# Contract Validation
# ---------------------------------------------------------------------------

class TestContractValidation:
    """Verify contract-specific validation rules."""

    def test_valid_contract_passes(self):
        data = {
            "parties": ["Acme Corp", "Globex Inc"],
            "effective_date": "2025-01-01",
            "expiry_date": "2025-12-31",
            "terms": "12-month agreement",
        }
        errors = ValidationWorker._validate_contract(data)
        assert errors == []

    def test_missing_parties(self):
        data = {
            "effective_date": "2025-01-01",
        }
        errors = ValidationWorker._validate_contract(data)
        assert "parties list is required and must not be empty" in errors

    def test_empty_parties_list(self):
        data = {
            "parties": [],
        }
        errors = ValidationWorker._validate_contract(data)
        assert "parties list is required and must not be empty" in errors

    def test_expiry_before_effective(self):
        data = {
            "parties": ["A", "B"],
            "effective_date": "2025-06-01",
            "expiry_date": "2025-01-01",  # Before effective
        }
        errors = ValidationWorker._validate_contract(data)
        assert "expiry_date must be after effective_date" in errors

    def test_expiry_equals_effective(self):
        data = {
            "parties": ["A", "B"],
            "effective_date": "2025-06-01",
            "expiry_date": "2025-06-01",  # Same day
        }
        errors = ValidationWorker._validate_contract(data)
        assert "expiry_date must be after effective_date" in errors

    def test_invalid_effective_date_format(self):
        data = {
            "parties": ["A", "B"],
            "effective_date": "Jan 1 2025",
        }
        errors = ValidationWorker._validate_contract(data)
        assert "effective_date is not a valid ISO-8601 date" in errors

    def test_contract_with_null_expiry_passes(self):
        data = {
            "parties": ["A", "B"],
            "effective_date": "2025-01-01",
            "expiry_date": None,
        }
        errors = ValidationWorker._validate_contract(data)
        assert errors == []


# ---------------------------------------------------------------------------
# Receipt Validation
# ---------------------------------------------------------------------------

class TestReceiptValidation:
    """Verify receipt-specific validation rules."""

    def test_valid_receipt_passes(self):
        data = {
            "merchant": "Coffee House",
            "total": 13.50,
            "date": "2024-12-01",
        }
        errors = ValidationWorker._validate_receipt(data)
        assert errors == []

    def test_missing_merchant(self):
        data = {
            "total": 10.0,
        }
        errors = ValidationWorker._validate_receipt(data)
        assert "merchant is required" in errors

    def test_missing_total(self):
        data = {
            "merchant": "Shop",
        }
        errors = ValidationWorker._validate_receipt(data)
        assert "total is required" in errors

    def test_zero_total(self):
        data = {
            "merchant": "Shop",
            "total": 0,
        }
        errors = ValidationWorker._validate_receipt(data)
        assert "total must be greater than zero" in errors

    def test_negative_total(self):
        data = {
            "merchant": "Shop",
            "total": -5.0,
        }
        errors = ValidationWorker._validate_receipt(data)
        assert "total must be greater than zero" in errors

    def test_invalid_receipt_date(self):
        data = {
            "merchant": "Shop",
            "total": 10.0,
            "date": "not-a-date",
        }
        errors = ValidationWorker._validate_receipt(data)
        assert "date is not a valid ISO-8601 date" in errors


# ---------------------------------------------------------------------------
# Report Validation
# ---------------------------------------------------------------------------

class TestReportValidation:
    """Verify report-specific validation rules."""

    def test_valid_report_passes(self):
        data = {
            "title": "Q3 Sales Report",
            "date": "2024-10-01",
        }
        errors = ValidationWorker._validate_report(data)
        assert errors == []

    def test_missing_title(self):
        data = {
            "date": "2024-10-01",
        }
        errors = ValidationWorker._validate_report(data)
        assert "title is required" in errors

    def test_invalid_report_date(self):
        data = {
            "title": "Report",
            "date": "October 2024",
        }
        errors = ValidationWorker._validate_report(data)
        assert "date is not a valid ISO-8601 date" in errors


# ---------------------------------------------------------------------------
# Common Validation
# ---------------------------------------------------------------------------

class TestCommonValidation:
    """Verify rules that apply to all document types."""

    def test_empty_data_fails(self):
        errors = ValidationWorker._validate_common({})
        assert "Extracted data is empty" in errors

    def test_non_empty_data_passes(self):
        errors = ValidationWorker._validate_common({"key": "value"})
        assert errors == []


# ---------------------------------------------------------------------------
# Full Validation Dispatch
# ---------------------------------------------------------------------------

class TestValidationDispatch:
    """Verify the _validate method dispatches to the correct type validator."""

    @pytest.fixture
    def worker(self):
        """Create a ValidationWorker with mocked init."""
        w = ValidationWorker.__new__(ValidationWorker)
        return w

    def test_invoice_validation_runs_both_common_and_type_rules(self, worker):
        data = {
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": 100.0,
        }
        from shared.events import DocumentType
        errors = worker._validate(DocumentType.INVOICE, data)
        # Common passes (data not empty), invoice-specific passes
        assert errors == []

    def test_other_type_only_runs_common_rules(self, worker):
        # DocumentType.OTHER has no type-specific validator in the map
        from shared.events import DocumentType
        data = {"some_field": "value"}
        errors = worker._validate(DocumentType.OTHER, data)
        assert errors == []

    def test_empty_data_fails_common_check_regardless_of_type(self, worker):
        from shared.events import DocumentType
        errors = worker._validate(DocumentType.INVOICE, {})
        assert "Extracted data is empty" in errors
