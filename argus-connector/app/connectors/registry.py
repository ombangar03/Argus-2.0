from app.connectors.rss.connector import RSSConnector
from app.connectors.nse.connector import NSEConnector
from app.connectors.sebi.connector import SEBIConnector

_sebi_connector = SEBIConnector()

CONNECTORS = {
    "rss": RSSConnector(),
    "nse_announcements": NSEConnector(),
    "nse_circular": NSEConnector(),
    # SEBI Circulars
    "sebi_circular": _sebi_connector,
    "sebi_circulars": _sebi_connector,
    # SEBI Orders (General + 11 specific categories)
    "sebi_orders": _sebi_connector,
    "sebi_order_sat": _sebi_connector,
    "sebi_order_chairperson": _sebi_connector,
    "sebi_order_settlement_board": _sebi_connector,
    "sebi_order_settlement_court": _sebi_connector,
    "sebi_order_rti": _sebi_connector,
    "sebi_order_corporatisation": _sebi_connector,
    "sebi_order_ao": _sebi_connector,
    "sebi_order_courts": _sebi_connector,
    "sebi_order_special_courts": _sebi_connector,
    "sebi_order_ed_cgm": _sebi_connector,
    "sebi_order_reg30a": _sebi_connector,
}


def get_connector(source_type: str):
    connector = CONNECTORS.get(source_type)

    if not connector:
        raise ValueError(f"Unsupported connector: {source_type}")

    return connector
