"""
SEBI connector package.
Provides discovery and fetching of SEBI Circulars and all 11 SEBI Order categories.
"""
from app.connectors.sebi.connector import SEBIConnector

__all__ = ["SEBIConnector"]
