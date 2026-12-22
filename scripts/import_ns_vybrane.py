#!/usr/bin/env python3
"""
import_ns_vybrane.py - cileny import konkretnich judikatu Nejvyssiho soudu.

Bezny sync_sbirka_ns.py bere jen Sbirku od CUTOFF_YEAR. Tento skript nahraje
vyjmenovana rozhodnuti bez ohledu na rok, ze dvou zdroju:
  sbirka:<ID>   - https://sbirka.nsoud.cz/sbirka/<ID>/
  nsoud:<UNID>  - https://rozhodnuti.nsoud.cz (rozhodnuti, ktera ve Sbirce nejsou)

POLOZKY = seznam oddeleny carkou. Dokumenty dostanou EMBED_PRIORITY
(300 = TOP v aplikaci). Uz ulozena rozhodnuti se preskoci, aby se jim
neprepsaly hotove embeddingy.
"""

import os
import re
import sys

import sync_sbirka_ns as ns

POLOZKY = [p.strip() for p in os.environ.get("POLOZKY", "").split(",") if p.strip()]
EMBED_PRIORITY = int(os.environ.get("EMBED_PRIORITY", "300"))

NSOUD_BASE = "https://rozhodnuti.nsoud.cz"
# Pevne ID, aby slo uvest v EMBED_SOURCE_IDS ve workflow embeddingu.
NSOUD_SOURCE_ID = "5b0c8f5e-6d0b-4c39-9a5e-3f1d7c2a8e41"


def get_or_create_nsoud_source():
    rows = ns.supabase_upsert("sources", [{
        "id": NSOUD_SOURCE_ID,
        "code": "rozhodnuti_nsoud",
        "name": "Rozhodnutí a stanoviska Nejvyššího soudu (rozhodnuti.nsoud.cz)",
        "base_url": NSOUD_BASE,
    }], on_conflict="code")
    return rows[0]["id"]


def parse_nsoud_page(html):
    """Metadata a text ze stranky rozhodnuti.nsoud.cz; None, kdyz chybi podstatne udaje."""
    text = ns.html_to_text(html)
    flat = re.sub(r"\s+", " ", text)

    ecli = re.search(r"ECLI:CZ:NS:\d{4}:[0-9A-Z.\-]+", flat)
    datum = re.search(r"Datum rozhodnutí\s*:\s*(\d{1,2})\.\s*(\d{1,2})\.\s*(\d{4})", flat)
    spzn = re.search(r"Spisová značka\s*:\s*(.+?)\s*ECLI\s*:", flat)
    typ = re.search(r"Typ rozhodnutí\s*:\s*(\w+)", flat)
    if not (ecli and datum and spzn and typ):
        return None

    d, m, y = (int(x) for x in datum.groups())
    spzn = spzn.group(1).strip()
    nazev = (f"{typ.group(1).capitalize()} Nejvyššího soudu ze dne {d}. {m}. {y}, "
             f"sp. zn. {spzn}, {ecli.group(0)}")

    # Navigace pred metadaty a poucna veta o tom, jak citovat, do textu nepatri.
    start = text.find("Právní věta")
    if start > 0:
        text = text[start:]
    text = re.sub(
        r"Citace rozhodnutí Nejvyššího soudu by měla obsahovat.*?dostupné na\s+www\.nsoud\.cz\s*\.?",
        "", text, count=1, flags=re.S)
    text = f"{nazev}\n\n{text.strip()}"
    if len(text) < 1000:
        return None
    return {"nazev": nazev, "datum_rozhodnuti": f"{y}-{m:02d}-{d:02d}",
            "spisova_znacka": spzn, "soud": "Nejvyšší soud", "plny_text": text}


def uloz(source_id, external_id, url, parsed):
    doc = ns.supabase_upsert("documents", [{
        "source_id": source_id,
        "external_id": external_id,
        "doc_type": "judikat_ns",
        "title": parsed["nazev"],
        "issuer": parsed["soud"],
        "decision_date": parsed["datum_rozhodnuti"],
        "url": url,
        "status": "platny",
        "embed_priority": EMBED_PRIORITY,
    }], on_conflict="source_id,external_id")[0]
    chunks = ns.chunk_text(parsed["plny_text"])
    ns.supabase_upsert("chunks", [
        {"document_id": doc["id"], "chunk_index": i, "content": c, "embedding": None}
        for i, c in enumerate(chunks)
    ], on_conflict="document_id,chunk_index")
    ns.log(f"  ulozeno: {parsed['nazev']} ({len(parsed['plny_text'])} znaku, {len(chunks)} chunku)")


def main():
    if not POLOZKY:
        sys.exit("POLOZKY je prazdne")
    zdroje = {"sbirka": ns.get_or_create_source(), "nsoud": get_or_create_nsoud_source()}
    hotove = {k: ns.get_existing_external_ids(v) for k, v in zdroje.items()}

    chyby = 0
    for polozka in POLOZKY:
        druh, _, ident = polozka.partition(":")
        if druh not in zdroje or not re.fullmatch(r"[0-9A-Fa-f]+", ident):
            ns.log(f"  [{polozka}] neplatny format")
            chyby += 1
            continue
        if ident in hotove[druh]:
            ns.log(f"  [{polozka}] uz je v databazi, preskakuji")
            continue
        if druh == "sbirka":
            url = f"{ns.BASE_URL}/sbirka/{ident}/"
        else:
            url = f"{NSOUD_BASE}/Judikatura/judikatura_ns.nsf/WebSearch/{ident}?openDocument"
        try:
            r = ns._get(url)
            if r is None:
                raise RuntimeError("stranka nedostupna")
            r.encoding = "utf-8"
            parsed = (ns.parse_decision_page(r.text, ident) if druh == "sbirka"
                      else parse_nsoud_page(r.text))
            if parsed is None:
                raise RuntimeError("stranku se nepodarilo zpracovat")
            uloz(zdroje[druh], ident, url, parsed)
        except Exception as e:
            ns.log(f"  [{polozka}] chyba: {e}")
            chyby += 1

    ns.log(f"=== Hotovo: polozek {len(POLOZKY)}, chyb {chyby} ===")
    if chyby:
        sys.exit(1)


if __name__ == "__main__":
    main()
