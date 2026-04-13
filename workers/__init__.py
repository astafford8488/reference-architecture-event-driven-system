"""
Worker services for the Intelligent Document Processing Pipeline.

Each worker consumes from a specific Kafka topic, performs its processing
stage, and publishes the result to the next topic in the pipeline:

    document.uploaded  → ClassificationWorker → document.classified
    document.classified → ExtractionWorker    → document.extracted
    document.extracted  → ValidationWorker    → document.validated / document.failed
    document.validated  → StorageWorker       → document.processed
"""
