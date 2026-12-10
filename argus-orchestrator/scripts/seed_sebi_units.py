# """
# Seed recurring SEBI Circulars and SEBI Orders schedules into MongoDB `scheduled_units`.

# Usage (from argus-orchestrator directory):
#     python -m scripts.seed_sebi_units
#     python -m scripts.seed_sebi_units --cadence 3600
#     python -m scripts.seed_sebi_units --all-orders
# """
# import argparse
# import asyncio
# import logging
# from datetime import datetime, timezone

# from app.core.logging import setup_logging
# from app.platform.mongodb import scheduled_units

# logger = logging.getLogger(__name__)

# SEBI_BASE_LISTING = "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes"

# SEBI_DEFAULT_UNITS = [
#     {
#         "unit_id": "sebi-circulars-default",
#         "term": "SEBI Circulars",
#         "source_type": "sebi_circulars",
#         "url": f"{SEBI_BASE_LISTING}&sid=1&ssid=7&smid=0",
#         "priority": "high",
#     },
#     {
#         "unit_id": "sebi-orders-all",
#         "term": "SEBI Enforcement Orders (All)",
#         "source_type": "sebi_orders",
#         "url": f"{SEBI_BASE_LISTING}&sid=2&ssid=9&smid=0",
#         "priority": "high",
#     },
# ]

# SEBI_ORDER_CATEGORY_UNITS = [
#     ("sebi-order-sat", "SEBI Orders of SAT", "sebi_order_sat", "1"),
#     ("sebi-order-chairperson", "SEBI Orders of Chairperson/Members", "sebi_order_chairperson", "2"),
#     ("sebi-order-settlement-board", "SEBI Settlement Orders (Board)", "sebi_order_settlement_board", "3"),
#     ("sebi-order-settlement-court", "SEBI Settlement Orders (Tribunal/Court)", "sebi_order_settlement_court", "146"),
#     ("sebi-order-rti", "SEBI Orders of AA under RTI Act", "sebi_order_rti", "4"),
#     ("sebi-order-corporatisation", "SEBI Corporatisation/Demutualisation Orders", "sebi_order_corporatisation", "5"),
#     ("sebi-order-ao", "SEBI Orders of AO", "sebi_order_ao", "6"),
#     ("sebi-order-courts", "SEBI Orders of Courts", "sebi_order_courts", "7"),
#     ("sebi-order-special-courts", "SEBI Orders of Special Courts", "sebi_order_special_courts", "77"),
#     ("sebi-order-ed-cgm", "SEBI Orders of ED / CGM", "sebi_order_ed_cgm", "133"),
#     ("sebi-order-reg30a", "SEBI Orders under Regulation 30A", "sebi_order_reg30a", "138"),
# ]


# async def seed_sebi_units(
#     cadence_seconds: int = 3600,
#     include_all_orders: bool = False,
#     limit: int = 25,
# ) -> dict:
#     """Upsert recurring SEBI scheduled_units in MongoDB."""
#     targets = list(SEBI_DEFAULT_UNITS)
#     if include_all_orders:
#         for unit_id, term, source_type, smid in SEBI_ORDER_CATEGORY_UNITS:
#             targets.append(
#                 {
#                     "unit_id": unit_id,
#                     "term": term,
#                     "source_type": source_type,
#                     "url": f"{SEBI_BASE_LISTING}&sid=2&ssid=9&smid={smid}",
#                     "priority": "normal",
#                 }
#             )

#     now = datetime.now(timezone.utc)
#     upserted = 0
#     updated = 0

#     for target in targets:
#         search_options = {
#             "source_type": target["source_type"],
#             "url": target["url"],
#         }
#         if limit > 0:
#             search_options["limit"] = limit

#         doc = {
#             "unit_id": target["unit_id"],
#             "platform": "sebi",
#             "priority": target["priority"],
#             "term": target["term"],
#             "cadence_seconds": cadence_seconds,
#             "schedule_type": "interval",
#             "timezone_name": "Asia/Kolkata",
#             "run_times": [],
#             "next_run_at": now,
#             "enabled": True,
#             "org_id": "argus-default",
#             "search_options": search_options,
#             "updated_at": now,
#         }

#         result = await scheduled_units.update_one(
#             {"unit_id": target["unit_id"]},
#             {"$set": doc, "$setOnInsert": {"created_at": now}},
#             upsert=True,
#         )
#         if result.upserted_id is not None:
#             upserted += 1
#         else:
#             updated += 1

#         logger.info("Upserted SEBI scheduled unit '%s' (%s)", target["unit_id"], target["source_type"])

#     return {"upserted": upserted, "updated": updated, "total": len(targets)}


# if __name__ == "__main__":
#     setup_logging()
#     parser = argparse.ArgumentParser(description="Seed recurring SEBI scheduled_units into MongoDB.")
#     parser.add_argument("--cadence", type=int, default=3600, help="Polling cadence in seconds (default: 3600).")
#     parser.add_argument("--all-orders", action="store_true", help="Also seed all 11 individual SEBI order categories.")
#     parser.add_argument("--limit", type=int, default=25, help="Max items per fetch (default: 25).")
#     args = parser.parse_args()

#     summary = asyncio.run(
#         seed_sebi_units(
#             cadence_seconds=args.cadence,
#             include_all_orders=args.all_orders,
#             limit=args.limit,
#         )
#     )
#     print(f"SEBI scheduled_units seed complete: {summary}")
