import argparse
import re
from dataclasses import dataclass
import json
from pathlib import Path
import traceback
from typing import Dict, Iterable, List, Optional, Tuple


THRESHOLD = 5000
BATCH_SIZE = 1000


def _escape_cypher_string(val: str) -> str:
    return (
        str(val)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", " ")
        .strip()
    )


def _to_cypher_literal(val: str) -> str:
    v = val.strip()
    if v.lower() == "null":
        return "null"
    if v.lower() in {"true", "false"}:
        return v.lower()
    if re.fullmatch(r"-?\d+", v) or re.fullmatch(r"-?\d+\.\d+", v):
        return v
    return f"\"{_escape_cypher_string(v)}\""


def _parse_unwind_rows(array_text: str) -> List[Dict[str, str]]:
    """
    Parse maps of the form: { key: "value", key2: 123, ... }
    Returns list of dicts (values preserved as raw tokens, without surrounding quotes for quoted strings).
    """
    rows: List[Dict[str, str]] = []
    # Use a non-nested map matcher (these UNWIND maps do not nest).
    for raw_map in re.findall(r"\{([^{}]*)\}", array_text, re.S):
        pairs = re.findall(
            r"(\w+)\s*:\s*(\"((?:\\.|[^\"\\])*)\"|[^,\}\]]+)",
            raw_map,
            re.S,
        )
        if not pairs:
            continue
        d: Dict[str, str] = {}
        for key, token, inner in pairs:
            if token.startswith("\"") and token.endswith("\""):
                d[key] = inner.replace('\\"', '"').replace("\\n", " ").replace("\n", " ").strip()
            else:
                d[key] = token.strip()
        rows.append(d)
    return rows


def _extract_unwind_blocks(cypher: str) -> List[Tuple[str, str]]:
    """
    Returns list of (full_match, array_text) for each UNWIND [ ... ] AS row in a cypher string.
    """
    blocks = []
    for m in re.finditer(r"(UNWIND\s*\[(.*?)\]\s*AS\s+row)", cypher, re.S):
        blocks.append((m.group(1), m.group(2)))
    return blocks


@dataclass
class ChangeSet:
    open_tag: str
    inner_xml: str
    close_tag: str

    def author(self) -> Optional[str]:
        m = re.search(r'author="([^"]+)"', self.open_tag)
        return m.group(1) if m else None


def _split_changesets(xml_text: str) -> Tuple[str, List[ChangeSet], str]:
    m = re.search(r"^(.*?<databaseChangeLog\b.*?>\s*)(.*)(\s*</databaseChangeLog>\s*)$", xml_text, re.S)
    if not m:
        raise ValueError("Could not locate <databaseChangeLog> wrapper.")
    header, body, footer = m.group(1), m.group(2), m.group(3)

    changesets: List[ChangeSet] = []
    for mcs in re.finditer(r"(<changeSet\b[^>]*>)(.*?)(</changeSet>)", body, re.S):
        changesets.append(ChangeSet(mcs.group(1), mcs.group(2), mcs.group(3)))

    if not changesets:
        raise ValueError("No <changeSet> blocks found.")

    return header, changesets, footer


def _rewrite_changeset_numeric_id(open_tag: str, new_id: int) -> str:
    if re.search(r'\bid="[^"]+"', open_tag):
        return re.sub(r'\bid="[^"]+"', f'id="{new_id}"', open_tag, count=1)
    return open_tag.replace("<changeSet", f'<changeSet id="{new_id}"', 1)


def _rewrite_small_unwind_to_per_row_changesets(cs: ChangeSet) -> List[ChangeSet]:
    """
    Convert every UNWIND block in a changeset into separate per-row changesets.

    This handles files where one <changeSet> contains multiple repeated blocks like:

        // -------- BATCH --------
        UNWIND [ ... ] AS row
        MERGE ...
        SET ...

        // -------- BATCH --------
        UNWIND [ ... ] AS row
        MERGE ...
        SET ...

    Each row becomes its own changeset.
    """
    m = re.search(
        r"(<neo4j:cypher><!\[CDATA\[(.*?)\]\]></neo4j:cypher>)",
        cs.inner_xml,
        re.S,
    )
    if not m:
        return [cs]

    full_cypher_xml = m.group(1)
    cypher = m.group(2)

    # Find every UNWIND block and its location.
    unwind_matches = list(
        re.finditer(r"UNWIND\s*\[(.*?)\]\s*AS\s+row", cypher, re.S)
    )

    if not unwind_matches:
        return [cs]

    rewritten: List[ChangeSet] = []

    for i, um in enumerate(unwind_matches):
        array_text = um.group(1)

        # Body starts right after "AS row"
        body_start = um.end()

        # Body ends right before the next batch marker / next UNWIND block,
        # or before the final closing brace for the last block.
        if i + 1 < len(unwind_matches):
            next_unwind_start = unwind_matches[i + 1].start()

            # Prefer cutting at the batch marker before next UNWIND, if present.
            between = cypher[body_start:next_unwind_start]
            marker = re.search(r"\n\s*//\s*-+\s*BATCH\s*-+\s*\n", between)
            if marker:
                body_end = body_start + marker.start()
            else:
                body_end = next_unwind_start
        else:
            # Last block: remove trailing CALL closing brace if present,
            # then we add a clean one ourselves.
            tail = cypher[body_start:]
            last_brace = tail.rfind("}")
            body_end = body_start + last_brace if last_brace != -1 else len(cypher)

        query_body = cypher[body_start:body_end].strip()
        rows = _parse_unwind_rows(array_text)

        for row in rows:
            new_body = query_body

            for k, v in row.items():
                new_body = re.sub(
                    rf"\brow\.{re.escape(k)}\b",
                    _to_cypher_literal(v),
                    new_body,
                )

            new_cypher = f"""
    CALL {{
    {new_body}
    }}
    """

            new_cypher_xml = (
                f"<neo4j:cypher><![CDATA[{new_cypher}]]></neo4j:cypher>"
            )

            new_inner = cs.inner_xml.replace(full_cypher_xml, new_cypher_xml, 1)
            rewritten.append(ChangeSet(cs.open_tag, new_inner, cs.close_tag))

    return rewritten


def _rewrite_large_unwind_to_batched_changesets(cs: ChangeSet) -> List[ChangeSet]:
    """
    Split a changeset containing a single huge UNWIND block into multiple changesets,
    each containing a chunked UNWIND list (keeps the CALL { ... } structure unchanged).
    """
    m = re.search(r"(<neo4j:cypher><!\[CDATA\[(.*?)\]\]></neo4j:cypher>)", cs.inner_xml, re.S)
    if not m:
        return [cs]
    full_cypher_xml, cypher = m.group(1), m.group(2)

    blks = _extract_unwind_blocks(cypher)
    if not blks:
        return [cs]
    full_unwind, array_text = blks[0]

    # Reconstruct map text chunks by reusing original raw map strings to preserve formatting as much as possible.
    raw_maps = re.findall(r"\{[^{}]*\}", array_text, re.S)
    if not raw_maps:
        return [cs]

    chunks: List[List[str]] = [raw_maps[i:i + BATCH_SIZE] for i in range(0, len(raw_maps), BATCH_SIZE)]
    out: List[ChangeSet] = []
    for chunk in chunks:
        new_array_text = "\n  " + ",\n  ".join([c.strip() for c in chunk]) + "\n"
        new_cypher = cypher.replace(array_text, new_array_text, 1)
        new_cypher_xml = f"<neo4j:cypher><![CDATA[{new_cypher}]]></neo4j:cypher>"
        new_inner = cs.inner_xml.replace(full_cypher_xml, new_cypher_xml, 1)
        out.append(ChangeSet(cs.open_tag, new_inner, cs.close_tag))
    return out


def rewrite_xml_file(in_path: Path, out_path: Path) -> Tuple[int, int]:
    xml_text = in_path.read_text(encoding="utf-8")
    header, changesets, footer = _split_changesets(xml_text)

    rewritten_sets: List[ChangeSet] = []
    total_rows_detected = 0
    total_rows_emitted = 0
    for cs in changesets:
        # count rows across UNWIND blocks (heuristic: first cypher block with UNWIND)
        m = re.search(r"(<neo4j:cypher><!\[CDATA\[(.*?)\]\]></neo4j:cypher>)", cs.inner_xml, re.S)
        cypher = m.group(2) if m else ""
        blks = _extract_unwind_blocks(cypher)
        if not blks:
            rewritten_sets.append(cs)
            continue

        _, array_text = blks[0]
        # Fast row count based on non-nested maps.
        raw_maps = re.findall(r"\{[^{}]*\}", array_text, re.S)
        row_count = len(raw_maps)
        total_rows_detected += row_count

        out_sets = _rewrite_small_unwind_to_per_row_changesets(cs)
        rewritten_sets.extend(out_sets)
        total_rows_emitted += len(out_sets)

    # Renumber ALL changesets sequentially to match your “1, 2, 3 …” requirement.
    out_body_parts: List[str] = []
    for i, cs in enumerate(rewritten_sets, start=1):
        open_tag = _rewrite_changeset_numeric_id(cs.open_tag, i)
        out_body_parts.append(open_tag + cs.inner_xml + cs.close_tag)

    out_text = header + "".join(out_body_parts) + footer
    out_path.write_text(out_text, encoding="utf-8")

    if total_rows_detected != total_rows_emitted:
        raise RuntimeError(
            f"Row mismatch for {in_path.name}: detected={total_rows_detected} emitted={total_rows_emitted}"
        )

    report_path = out_path.with_suffix(out_path.suffix + ".report.json")
    report_path.write_text(
        json.dumps(
            {
                "input_file": str(in_path),
                "output_file": str(out_path),
                "changesets_before": len(changesets),
                "changesets_after": len(rewritten_sets),
                "rows_detected_from_unwind": total_rows_detected,
                "rows_emitted": total_rows_emitted,
                "threshold": THRESHOLD,
                "batch_size": BATCH_SIZE,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    return (len(changesets), len(rewritten_sets), total_rows_detected)


def main():
    ap = argparse.ArgumentParser(description="Rewrite Liquibase XML changesets to new batching rules.")
    ap.add_argument("--root", default="/Users/apple/Documents/FNL/bento-mdb/data", help="Root folder containing obib/ and uberon/")
    ap.add_argument("--folders", nargs="*", default=["obib", "uberon"], help="Subfolders under root to process")
    ap.add_argument("--in-place", action="store_true", help="Overwrite files (creates .bak backups)")
    ap.add_argument("--out-dir", default=None, help="If set, write outputs into this directory")
    ap.add_argument("--prefix", default="", help="Prefix for output filenames (e.g. new_)")
    args = ap.parse_args()

    root = Path(args.root)
    targets: List[Path] = []
    for folder in args.folders:
        targets.extend(sorted((root / folder).glob("*.xml")))

    if not targets:
        raise SystemExit(f"No .xml files found under {root} for folders {args.folders}")

    out_dir = Path(args.out_dir) if args.out_dir else None
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)

    # Process smaller files first so you get results quickly.
    targets = sorted(targets, key=lambda p: (p.stat().st_size, p.name))

    for p in targets:
        if args.in_place:
            out_path = p
        else:
            if out_dir:
                out_path = out_dir / f"{args.prefix}{p.name}"
            else:
                out_path = p.with_suffix(".updated.xml")

        if not args.in_place and out_path.exists():
            raise SystemExit(f"Refusing to overwrite existing output file: {out_path}")

        print(f"Starting: {p} ({p.stat().st_size} bytes)")

        if args.in_place:
            bak = p.with_suffix(p.suffix + ".bak")
            bak.write_text(p.read_text(encoding="utf-8"), encoding="utf-8")

        try:
            st = p.stat()
            # Handle sparse placeholder files (logical size but no blocks) or truly empty files.
            if getattr(st, "st_blocks", 0) == 0:
                # If it's truly zero-length, it's empty; if it's sparse, it behaves like empty content.
                report_path = out_path.with_suffix(out_path.suffix + ".report.json") if not args.in_place else p.with_suffix(p.suffix + ".report.json")
                report_path.write_text(
                    json.dumps(
                        {
                            "input_file": str(p),
                            "output_file": str(out_path),
                            "status": "skipped_empty_or_sparse",
                            "reason": "Input file has 0 allocated blocks (sparse placeholder) and cannot be parsed as XML",
                            "input_size_bytes": st.st_size,
                            "input_blocks": getattr(st, "st_blocks", None),
                        },
                        indent=2,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                print(f"{p.name}: skipped (empty/sparse placeholder). Wrote {report_path.name}")
                continue

            before_cs, after_cs, rows = rewrite_xml_file(p, out_path)
            print(
                f"{p.name}: changeSets {before_cs} -> {after_cs}, rows={rows} "
                f"({'in-place' if args.in_place else out_path.name})"
            )
        except Exception as e:
            report_path = out_path.with_suffix(out_path.suffix + ".report.json") if not args.in_place else p.with_suffix(p.suffix + ".report.json")
            report_path.write_text(
                json.dumps(
                    {
                        "input_file": str(p),
                        "output_file": str(out_path),
                        "status": "error",
                        "error": str(e),
                        "traceback": traceback.format_exc(),
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
            print(f"{p.name}: ERROR (see {report_path.name})")


if __name__ == "__main__":
    main()