-- =============================================================================
-- Intelligent Document Processing Pipeline — Database Initialization
-- =============================================================================
-- This script runs automatically on first PostgreSQL container start.
-- =============================================================================

-- Create enum types
CREATE TYPE document_status AS ENUM (
    'UPLOADED',
    'CLASSIFYING',
    'EXTRACTING',
    'VALIDATING',
    'COMPLETED',
    'FAILED'
);

CREATE TYPE document_type AS ENUM (
    'INVOICE',
    'CONTRACT',
    'RECEIPT',
    'REPORT',
    'OTHER'
);

-- =============================================================================
-- Documents table
-- =============================================================================
CREATE TABLE IF NOT EXISTS documents (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    filename            VARCHAR NOT NULL,
    content_type        VARCHAR,
    file_size           INTEGER,
    storage_path        VARCHAR,
    document_type       document_type,
    extracted_data      JSONB,
    validation_status   VARCHAR,
    validation_errors   JSONB,
    processing_status   document_status NOT NULL DEFAULT 'UPLOADED',
    retry_count         INTEGER DEFAULT 0,
    error_message       TEXT,
    raw_text            TEXT,
    confidence_score    FLOAT,
    correlation_id      UUID,
    created_at          TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMP NOT NULL DEFAULT NOW(),
    processed_at        TIMESTAMP
);

-- =============================================================================
-- Processing events table (event sourcing / audit trail / outbox)
-- =============================================================================
CREATE TABLE IF NOT EXISTS processing_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id     UUID NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    event_type      VARCHAR NOT NULL,
    event_data      JSONB,
    published       BOOLEAN DEFAULT FALSE,
    correlation_id  UUID,
    worker_name     VARCHAR,
    status          VARCHAR,
    error_message   TEXT,
    duration_ms     INTEGER,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

-- =============================================================================
-- Indexes
-- =============================================================================
CREATE INDEX idx_documents_correlation_id ON documents(correlation_id);
CREATE INDEX idx_documents_processing_status ON documents(processing_status);
CREATE INDEX idx_documents_created_at ON documents(created_at DESC);
CREATE INDEX idx_documents_document_type ON documents(document_type);
CREATE INDEX idx_documents_status_created ON documents(processing_status, created_at DESC);

CREATE INDEX idx_processing_events_document_id ON processing_events(document_id);
CREATE INDEX idx_processing_events_correlation_id ON processing_events(correlation_id);
CREATE INDEX idx_processing_events_event_type ON processing_events(event_type);
CREATE INDEX idx_processing_events_created_at ON processing_events(created_at DESC);
CREATE INDEX idx_processing_events_unpublished ON processing_events(published, created_at) WHERE published = FALSE;

-- =============================================================================
-- Updated_at trigger function
-- =============================================================================
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trigger_documents_updated_at
    BEFORE UPDATE ON documents
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- =============================================================================
-- Sample configuration data (optional)
-- =============================================================================
CREATE TABLE IF NOT EXISTS pipeline_config (
    key         VARCHAR(128) PRIMARY KEY,
    value       JSONB NOT NULL,
    description TEXT,
    created_at  TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TRIGGER trigger_pipeline_config_updated_at
    BEFORE UPDATE ON pipeline_config
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

INSERT INTO pipeline_config (key, value, description) VALUES
    ('classification_prompt', '"Classify the following document into one of these categories: invoice, contract, receipt, report. Return only the category name."'::jsonb, 'System prompt for document classification'),
    ('extraction_prompts', '{
        "invoice": "Extract the following fields from this invoice: invoice_number, date, vendor_name, total_amount, line_items, tax_amount, due_date, payment_terms.",
        "contract": "Extract the following fields from this contract: parties, effective_date, termination_date, key_terms, value, governing_law.",
        "receipt": "Extract the following fields from this receipt: merchant_name, date, items, subtotal, tax, total, payment_method.",
        "report": "Extract the following fields from this report: title, author, date, summary, key_findings, recommendations."
    }'::jsonb, 'Per-type extraction prompts'),
    ('validation_rules', '{
        "invoice": {"required_fields": ["invoice_number", "date", "vendor_name", "total_amount"]},
        "contract": {"required_fields": ["parties", "effective_date"]},
        "receipt": {"required_fields": ["merchant_name", "date", "total"]},
        "report": {"required_fields": ["title", "date"]}
    }'::jsonb, 'Per-type validation rules'),
    ('max_file_size_bytes', '52428800'::jsonb, 'Maximum upload file size (50 MB)'),
    ('supported_content_types', '["application/pdf", "text/plain", "image/png", "image/jpeg", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"]'::jsonb, 'Allowed file content types')
ON CONFLICT (key) DO NOTHING;
