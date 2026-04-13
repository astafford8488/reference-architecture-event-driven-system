"""
Notification service for the Intelligent Document Processing Pipeline.

Consumes terminal events (document.processed, document.failed) and delivers
webhook notifications with retry logic and structured audit logging.
"""
