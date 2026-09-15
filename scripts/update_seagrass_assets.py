"""Overlay seagrass-family taxonomy from current WoRMS exports onto a draft SQLite asset.

Updates taxa under Zosteraceae, Posidoniaceae, Cymodoceaceae, and Hydrocharitaceae
from the new WoRMS map (full replace / insert), writes a new SQLite file, recreates
obis.aphia_staging as a full copy of obis.aphia (structure + indexes), then upserts
the seagrass rows into staging.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import sqlite3

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from termcolor import colored

from aphiasync.aphiainfo import AphiaInfo
from aphiasync.sync import sync_dict
from aphiasync.util import update_external, update_hab, update_redlist_by_name, update_wrims
from aphiasync.worms import CLASSIFICATION_FIELDS, RECORD_FIELDS, build_worms_map, export_to_sqlite


logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
load_dotenv()

# Config
INPUT_DB = "/Volumes/acasis/worms/worms_draft_20260522.db"
OUTPUT_DB = "/Volumes/acasis/worms/worms_draft_20260915.db"
NEW_SOURCES = [
    "/Volumes/acasis/worms/WoRMS_DwC-A_2026-07-01",
    "/Volumes/acasis/worms/WoRMS_OBIS_2026-07-01",
]
HAB_PATH = "/Volumes/acasis/worms/WoRMS_OBIS_HAB_20250911"
WRIMS_PATH = "/Volumes/acasis/worms/WoRMS_WRiMS_20250911"
REDLIST_PATH = "data/redlist.tsv"
EXTERNAL_PATH = "data/external.tsv"
POSTGRES_TABLE = "aphia_staging"
POSTGRES_SOURCE_TABLE = "aphia"
POSTGRES_SCHEMA = "obis"
POSTGRES_BATCH_SIZE = 10000

# Family anchors (plus order for the guard)
FAMILY_IDS = {
    "143770": "Zosteraceae",
    "143769": "Posidoniaceae",
    "143768": "Cymodoceaceae",
    "143751": "Hydrocharitaceae",
}
ORDER_ID = "153491"
ORDER_NAME = "Alismatales"

VERIFY_IDS = ("145796", "1873041", "495082")


def int_if_not_none(value):
    return int(value) if value is not None and value != "" else None


def load_worms_map_from_sqlite(sqlite_path: str) -> dict:
    """Load parsed.record JSON into a worms_map keyed by AphiaID string."""
    logging.info("Loading worms map from %s", sqlite_path)
    con = sqlite3.connect(sqlite_path)
    con.row_factory = sqlite3.Row
    cur = con.cursor()
    cur.execute("SELECT aphiaid, record FROM parsed")
    worms_map = {}
    for row in cur:
        aphiaid = str(row["aphiaid"])
        record = json.loads(row["record"])
        worms_map[aphiaid] = record
    con.close()
    logging.info("Loaded %s taxa from SQLite", len(worms_map))
    return worms_map


def family_id_of(record: dict) -> str | None:
    fid = record.get("familyid")
    if fid is None:
        return None
    return str(fid)


def ids_in_target_families(worms_map: dict) -> set[str]:
    target = set(FAMILY_IDS)
    return {tid for tid, obj in worms_map.items() if family_id_of(obj) in target}


def anchor_snapshot(worms_map: dict, tid: str) -> tuple:
    obj = worms_map.get(tid)
    if obj is None:
        return None
    return (
        tid,
        obj.get("scientificname"),
        obj.get("rank"),
        (str(obj.get("status")).strip().lower() if obj.get("status") is not None else None),
    )


def assert_anchors_match(draft_map: dict, new_map: dict) -> None:
    """Abort unless Alismatales + four family anchors match between draft and new map."""
    anchors = {ORDER_ID: ORDER_NAME, **FAMILY_IDS}
    mismatches = []
    for tid, expected_name in anchors.items():
        d = anchor_snapshot(draft_map, tid)
        n = anchor_snapshot(new_map, tid)
        if d is None:
            mismatches.append(f"draft missing anchor {tid} ({expected_name})")
            continue
        if n is None:
            mismatches.append(f"new map missing anchor {tid} ({expected_name})")
            continue
        if d != n:
            mismatches.append(f"anchor {tid} differs: draft={d} new={n}")
        if d[1] != expected_name and n[1] != expected_name:
            # name may vary slightly; warn but only fail on id/status/rank tuple mismatch above
            logging.warning(
                "Anchor %s scientificname %r (expected %r)",
                tid,
                d[1],
                expected_name,
            )
    if mismatches:
        for msg in mismatches:
            logging.error(msg)
        raise SystemExit("Seagrass family/order anchors do not match; refusing to update")
    logging.info(
        colored("Anchors OK: Alismatales + four seagrass families match draft and new map", "green")
    )


def overlay_seagrass(base_map: dict, new_map: dict, target_ids: set[str]) -> tuple[dict, dict]:
    """
    Upsert all target_ids present in new_map into base_map.
    Returns (updated_subset_for_postgres, stats).
    """
    updated_subset = {}
    n_added = 0
    n_updated = 0
    orphans = []

    for tid in sorted(target_ids, key=int):
        if tid not in new_map:
            if tid in base_map:
                orphans.append(tid)
            continue
        new_obj = copy.deepcopy(new_map[tid])
        if tid in base_map:
            n_updated += 1
        else:
            n_added += 1
        base_map[tid] = new_obj
        updated_subset[tid] = new_obj

    stats = {
        "n_added": n_added,
        "n_updated": n_updated,
        "n_orphans": len(orphans),
        "orphans_sample": orphans[:20],
        "n_upserted": len(updated_subset),
    }
    return updated_subset, stats


def worms_obj_to_aphia_row(aphiaid: str, obj: dict) -> dict:
    info = AphiaInfo({}, {}, None, None, None)
    sync_dict(info.record, obj, RECORD_FIELDS)
    sync_dict(info.classification, obj, CLASSIFICATION_FIELDS)
    info.record["lsid"] = f"urn:lsid:marinespecies.org:taxname:{info.record['AphiaID']}"
    return {
        "id": int(aphiaid),
        "record": json.dumps(info.record),
        "classification": json.dumps(info.classification),
        "wrims": obj.get("wrims"),
        "hab": obj.get("hab"),
        "redlist_category": obj.get("redlist_category"),
        "bold_id": int_if_not_none(obj.get("bold_id")),
        "ncbi_id": int_if_not_none(obj.get("ncbi_id")),
    }


def postgres_connect():
    return psycopg2.connect(
        "host='%s' dbname='%s' user='%s' password='%s' options='-c statement_timeout=%s'"
        % (
            os.getenv("DB_HOST"),
            os.getenv("DB_DB"),
            os.getenv("DB_USER"),
            os.getenv("DB_PASSWORD"),
            os.getenv("DB_TIMEOUT"),
        )
    )


def recreate_staging_from_aphia(
    schema: str = POSTGRES_SCHEMA,
    source: str = POSTGRES_SOURCE_TABLE,
    staging: str = POSTGRES_TABLE,
) -> None:
    """Drop and recreate staging as a full copy of aphia, including indexes and constraints."""
    logging.info("Recreating %s.%s from %s.%s (INCLUDING ALL)", schema, staging, schema, source)
    conn = postgres_connect()
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {schema}.{staging}")
    cur.execute(f"CREATE TABLE {schema}.{staging} (LIKE {schema}.{source} INCLUDING ALL)")
    logging.info("Copying all rows from %s.%s into %s.%s", schema, source, schema, staging)
    cur.execute(f"INSERT INTO {schema}.{staging} SELECT * FROM {schema}.{source}")
    conn.commit()
    cur.execute(f"SELECT COUNT(*) FROM {schema}.{staging}")
    n = cur.fetchone()[0]
    cur.close()
    conn.close()
    logging.info("Created %s.%s with %s rows (structure + indexes from %s)", schema, staging, n, source)


def upsert_into_postgres(rows_by_id: dict, table: str, schema: str = POSTGRES_SCHEMA) -> None:
    if not rows_by_id:
        logging.info("No rows to upsert into postgres")
        return

    insert_query = f"""
        INSERT INTO {schema}.{table} (
            id, record, classification, wrims, hab, redlist_category, bold_id, ncbi_id
        ) VALUES (
            %(id)s, %(record)s, %(classification)s, %(wrims)s, %(hab)s,
            %(redlist_category)s, %(bold_id)s, %(ncbi_id)s
        ) ON CONFLICT (id) DO UPDATE SET
            record = EXCLUDED.record,
            classification = EXCLUDED.classification,
            wrims = EXCLUDED.wrims,
            hab = EXCLUDED.hab,
            redlist_category = EXCLUDED.redlist_category,
            bold_id = EXCLUDED.bold_id,
            ncbi_id = EXCLUDED.ncbi_id;
    """

    conn = postgres_connect()
    cur = conn.cursor()
    records = []
    n = len(rows_by_id)
    for index, aphiaid in enumerate(rows_by_id):
        records.append(worms_obj_to_aphia_row(aphiaid, rows_by_id[aphiaid]))
        if len(records) >= POSTGRES_BATCH_SIZE:
            psycopg2.extras.execute_batch(cur, insert_query, records)
            records = []
            logging.info("Upserted into %s.%s: %s / %s", schema, table, index + 1, n)
    if records:
        psycopg2.extras.execute_batch(cur, insert_query, records)
    conn.commit()
    cur.close()
    conn.close()
    logging.info("Upserted %s rows into %s.%s", n, schema, table)


def print_report(stats: dict, base_map: dict) -> None:
    print()
    print(colored("═" * 72, "cyan"))
    print(colored("  Seagrass clade overlay", "cyan", attrs=["bold"]))
    print(colored("═" * 72, "cyan"))
    print(f"  Added (new IDs):     {stats['n_added']}")
    print(f"  Updated (existing):  {stats['n_updated']}")
    print(f"  Upserted total:      {stats['n_upserted']}")
    print(f"  Orphans (draft only, left unchanged): {stats['n_orphans']}")
    if stats["orphans_sample"]:
        print(f"    sample: {', '.join(stats['orphans_sample'])}")
    print()
    print(colored("  Verification IDs", "yellow", attrs=["bold"]))
    for tid in VERIFY_IDS:
        obj = base_map.get(tid)
        if obj is None:
            print(f"    {tid}: MISSING")
            continue
        print(
            f"    {tid}: {obj.get('scientificname')!r}  "
            f"status={obj.get('status')!r}  "
            f"valid_AphiaID={obj.get('valid_AphiaID')!r}  "
            f"familyid={obj.get('familyid')!r}"
        )
    print()
    print(colored("  Family anchors in result map", "yellow", attrs=["bold"]))
    for tid, name in {ORDER_ID: ORDER_NAME, **FAMILY_IDS}.items():
        obj = base_map.get(tid)
        if obj is None:
            print(f"    {tid} ({name}): MISSING")
        else:
            print(f"    {tid} ({name}): {obj.get('scientificname')!r} / {obj.get('status')!r}")
    print(colored("═" * 72, "cyan"))
    print()


def main():
    draft_map = load_worms_map_from_sqlite(INPUT_DB)

    logging.info("Building new WoRMS map from %s", NEW_SOURCES)
    new_map = build_worms_map(NEW_SOURCES)
    update_redlist_by_name(new_map, REDLIST_PATH)
    update_hab(new_map, HAB_PATH)
    update_wrims(new_map, WRIMS_PATH)
    update_external(new_map, EXTERNAL_PATH)

    assert_anchors_match(draft_map, new_map)

    draft_ids = ids_in_target_families(draft_map)
    new_ids = ids_in_target_families(new_map)
    target_ids = draft_ids | new_ids
    logging.info(
        "Target IDs: %s (draft families %s, new families %s)",
        len(target_ids),
        len(draft_ids),
        len(new_ids),
    )

    updated_subset, stats = overlay_seagrass(draft_map, new_map, target_ids)
    print_report(stats, draft_map)

    if os.path.exists(OUTPUT_DB):
        raise SystemExit(f"Refusing to overwrite existing {OUTPUT_DB}")
    logging.info("Exporting updated map to %s", OUTPUT_DB)
    export_to_sqlite(draft_map, OUTPUT_DB)

    recreate_staging_from_aphia()
    logging.info("Upserting seagrass clade into %s.%s", POSTGRES_SCHEMA, POSTGRES_TABLE)
    upsert_into_postgres(updated_subset, POSTGRES_TABLE)


if __name__ == "__main__":
    main()
