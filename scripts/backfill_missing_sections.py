"""
Jednorazove doplneni paragrafu s vice pismeny (§ 35ba, § 110zzb) do reshardu.

Synchronizace brala jen paragrafy s nejvys jednim pismenem, takze tyto chybi ve vsech
ulozenych zneních. Opraveny regex je doplni jen u predpisu, ktere se znovu zmeni;
nezmenene synchronizace preskakuje. Tento skript je doplni do VSECH ulozenych zneni.

Jen PRIDAVA useky, nic nemaze ani neprepisuje. Usek, ktery uz zneni ma, preskoci, lze ho
proto spustit opakovane. Bez WRITE=1 nic nezapise a jen vypise souhrn. Embedding useku
aktualnich zneni doplni embed_zakony_neon.py.

Vraceni zpet: id pridanych useku jsou v souboru LOG_FILE.
"""
import bisect
import os
import re
import uuid
from collections import Counter, defaultdict

import ijson
import psycopg2.extras

import sync_esbirka_text as fetcher
from reshard_and_clean_zakony import SHARD_BUDGET_BYTES, clean_html, cz_search_text, get_shard_size_bytes, log
from sync_esbirka_text_reshard import SOURCE_ID, Shards

WRITE = os.environ.get("WRITE") == "1"
LOG_FILE = os.environ.get("LOG_FILE", "backfill_missing_sections_ids.txt")
MULTI = re.compile(r"§\s*(\d+[a-z]{2,})")
MULTI_IRI = re.compile(r"/par_\d+[a-z]{2,}(?:/|$)")
VERSION_URL = re.compile(r"/sb/\d{4}/\d+/\d{4}-\d{2}-\d{2}$")


def version_of(version_iri, url):
    if version_iri:
        return version_iri
    m = VERSION_URL.search(url or "")
    return "esel-esb:eli/cz" + m.group(0) if m else None


def load_documents(shards):
    """verze -> [(shard, document_id, posledni chunk_index, existujici nadpisy)]"""
    out, skipped = defaultdict(list), 0
    for name in shards.conn:
        conn = shards.live(name)
        with conn.cursor() as cur:
            cur.execute(
                "select d.id, d.version_iri, d.url, max(c.chunk_index), "
                "array_remove(array_agg(distinct c.heading) filter (where c.heading ~ '^§\\s*\\d+[a-z]{2,}$'), null) "
                "from documents d join chunks c on c.document_id = d.id "
                "where d.source_id = %s and d.doc_type <> 'duvodova_zprava' group by d.id", (SOURCE_ID,))
            for doc_id, version_iri, url, last, have in cur.fetchall():
                v = version_of(version_iri, url)
                if v is None:
                    skipped += 1
                    continue
                out[v].append((name, str(doc_id), last, set(have or [])))
        conn.commit()
    log(f"Zneni k prohledani: {len(out)}, dokumentu bez urcitelneho zneni: {skipped}")
    return out


def scan(versions):
    """Jeden pruchod 003: uzly chybejicich paragrafu a fragmenty pod nimi."""
    ordered = sorted(versions)
    nodes, frags = defaultdict(list), defaultdict(list)
    for item in ijson.items(fetcher.fetch_gunzip_stream("003PravniAktZneniFragment.json.gz"), "položky.item"):
        iri = item.get("iri") or ""
        citace = (item.get("znění-fragment-citace") or "").strip()
        is_node = MULTI.fullmatch(citace)
        if not is_node and not MULTI_IRI.search(iri):
            continue
        i = bisect.bisect_right(ordered, iri) - 1
        if i < 0 or not iri.startswith(ordered[i] + "/"):
            continue
        order = item.get("znění-fragment-hierarchie-hex") or ""
        if is_node:
            nodes[ordered[i]].append((order, iri, "§ " + is_node.group(1)))
        fid = (item.get("právní-akt-fragment") or {}).get("fragment-id")
        if fid is not None:
            frags[ordered[i]].append((order, iri, fid))
    for d in (nodes, frags):
        for v in d.values():
            v.sort()
    return nodes, frags


def main():
    shards = Shards()
    docs = load_documents(shards)
    nodes, frags = fetcher._with_retry(lambda: scan(docs), label="Skenovani fragmentu verzi (003)")
    sections = defaultdict(list)  # verze -> [(nadpis, [fragment-id])]
    for v, found in nodes.items():
        for _, iri, heading in found:
            ids = [fid for _, f_iri, fid in frags[v] if f_iri == iri or f_iri.startswith(iri + "/")]
            sections[v].append((heading, ids))
    wanted = {fid for found in sections.values() for _, ids in found for fid in ids}
    if not wanted:
        log("V datech e-Sbirky neni zadny paragraf s vice pismeny, konec.")
        return
    texts = fetcher._with_retry(lambda: fetcher.fetch_fragment_texts(wanted), label="Nacteni textu (004)")

    rows, empty, laws = defaultdict(list), 0, Counter()
    for v, found in sections.items():
        for name, doc_id, last, have in docs[v]:
            for heading, ids in found:
                if heading in have:
                    continue
                content = clean_html(" ".join(texts[i] for i in ids if i in texts))
                if not content:
                    empty += 1
                    continue
                last += 1
                rows[name].append((str(uuid.uuid4()), doc_id, last, heading, content, cz_search_text(content)))
                have.add(heading)
                laws["/".join(v.split("/")[-3:-1][::-1])] += 1
    log(f"Bez textu preskoceno: {empty}")
    log("Nejvic doplnenych useku: " + ", ".join(f"{k}: {n}" for k, n in laws.most_common(40)))

    for name in shards.conn:
        batch = rows.get(name, [])
        conn = shards.live(name)
        size = get_shard_size_bytes(conn)
        # Text, jeho tsvector a budouci embedding s indexem.
        need = sum(2 * len(r[4].encode()) + 3000 for r in batch)
        log(f"{name}: {len(batch)} useku, velikost {size >> 20} MB, odhad narustu {need >> 20} MB")
        if not batch or not WRITE:
            continue
        if size + need > SHARD_BUDGET_BYTES:
            log(f"! {name}: presahlo by rozpocet shardu, NEZAPISUJI")
            continue
        with open(LOG_FILE, "a") as f:
            f.writelines(f"{name} {r[0]}\n" for r in batch)
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur, "insert into chunks (id, document_id, chunk_index, heading, content, search_tsv) values %s",
                batch, template="(%s,%s,%s,%s,%s,to_tsvector('simple', %s))", page_size=200)
        conn.commit()
        log(f"{name}: zapsano")
    shards.close()


if __name__ == "__main__":
    main()
