"""
API gateway service for the Intelligent Document Processing Pipeline.

Receives document uploads, stores metadata in Postgres, publishes events
to Kafka, and exposes query endpoints for document status and audit trails.
"""
