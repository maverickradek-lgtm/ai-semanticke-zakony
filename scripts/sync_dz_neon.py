"""
Fetcher duvodovych zprav (psp.cz) PRIMO do Neon shardu zakonu (reshardy 01-09)
+ embedding z poolu Gemini klicu (GEMINI_API_KEY_POOL).

Nahrazuje sync_psp_tisky.py, ktery pracoval s hlavni Supabase databazi (ta je od
presunu zakonu do Neonu prazdna, takze nemel co zpracovat). Funkce pro psp.cz
(find_historie_link, find_pdf_idd, extract_duvodova_zprava, split_into_chunks)
se pouzivaji z sync_psp_tisky.py.

Duvodova zprava se uklada do TOHO SAMEHO shardu jako zakon, ktery vysvetluje
(documents.explains_document_id), s external_id dz-CISLO/ROK a doc_type
duvodova_zprava - stejne jako drivejsi zaznamy.

Beh: faze 1 = hledani a ulozeni novych zprav, faze 2 = embedding chunku
duvodovych zprav z poolu klicu (pri 429 se prepne na dalsi klic).
"""

import os
import sys
import time

import psycopg2
import requests

# sync_psp_tisky cte SUPABASE_* z prostredi uz pri importu - tady je nepotrebujeme
os.environ.setdefault("SUPABASE_URL", "https://dmnenjykqhxkipxulhxr.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "nepouzito")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sync_psp_tisky as psp

SHARD_ENVS = ["NEON_RESHARD_%02d_DB_URL" % i for i in range(1, 10)]
DZ_SOURCE_ID = "f85f2391-9462-4ebc-afe0-2bd86e12b772"
EMBED_MODEL = "gemini-embedding-001"
EMBED_DIM = 256
GEMINI_API_KEY_POOL = [k.strip() for k in os.environ.get("GEMINI_API_KEY_POOL", "").split(",") if k.strip()]

MAX_ITEMS = int(os.environ.get("MAX_ITEMS", "40"))
MAX_ATTEMPTS = int(os.environ.get("MAX_ATTEMPTS", "250"))
RECHECK_AFTER_DAYS = int(os.environ.get("RECHECK_AFTER_DAYS", "30"))
TIME_BUDGET_SECONDS = int(os.environ.get("TIME_BUDGET_SECONDS", "3000"))
FETCH_SHARE = 0.5  # cast casoveho rozpoctu pro hledani novych zprav, zbytek na embedding
CANDIDATES_PER_SHARD = 150
FIRST_PSP_YEAR = 1993  # starsi zakony nemaji snemovni tisk v otevrenych datech

START = time.time()
_STATE = {"had_errors": False}


def log(*a):
    print(*a, flush=True)


def time_left():
    return TIME_BUDGET_SECONDS - (time.time() - START)


def db_connect(url):
    last = None
    for attempt in range(4):
        try:
            return psycopg2.connect(url, connect_timeout=15, keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3)
        except Exception as e:
            last = e
            log("db_connect selhalo (pokus %d/4): %s" % (attempt + 1, e))
            time.sleep(3)
    raise last


def open_shards():
    shards = []
    for env in SHARD_ENVS:
        url = os.environ.get(env)
        if not url:
            log("INFO: %s neni nastaveno, shard preskakuji" % env)
            continue
        conn = db_connect(url)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                "create table if not exists psp_dz_check_log ("
                "document_id uuid primary key, checked_at timestamptz not null default now(), result text)"
            )
        shards.append((env.replace("NEON_", "").replace("_DB_URL", ""), conn))
    return shards


def get_candidates(conn):
    with conn.cursor() as cur:
        cur.execute(
            "select z.id, z.predpis_cislo, z.predpis_rok from documents z "
            "where z.doc_type = 'zakon' and z.is_current and z.predpis_cislo is not null "
            "and z.predpis_rok >= %s "
            "and not exists (select 1 from documents d where d.explains_document_id = z.id "
                "or d.external_id = 'dz-' || z.predpis_cislo || '/' || z.predpis_rok) "
            "and not exists (select 1 from psp_dz_check_log l where l.document_id = z.id "
            "and l.checked_at > now() - %s::interval) "
            "order by z.embed_priority desc, z.predpis_rok desc, z.predpis_cislo desc limit %s",
            (FIRST_PSP_YEAR, "%d days" % RECHECK_AFTER_DAYS, CANDIDATES_PER_SHARD),
        )
        return cur.fetchall()


def mark_checked(conn, law_id, result):
    with conn.cursor() as cur:
        cur.execute(
            "insert into psp_dz_check_log (document_id, result) values (%s, %s) "
            "on conflict (document_id) do update set checked_at = now(), result = excluded.result",
            (law_id, result),
        )


def save_dz(conn, law_id, cislo, rok, tiskt_url, parts):
    with conn.cursor() as cur:
        cur.execute(
            "insert into documents (id, source_id, external_id, doc_type, title, url, status, is_current, explains_document_id) "
            "values (gen_random_uuid(), %s, %s, 'duvodova_zprava', %s, %s, 'platny', true, %s) "
            "on conflict (source_id, external_id) do nothing returning id",
            (
                DZ_SOURCE_ID,
                "dz-%s/%s" % (cislo, rok),
                "Duvodova zprava k zakonu c. %s/%s Sb." % (cislo, rok),
                tiskt_url,
                law_id,
            ),
        )
        row = cur.fetchone()
        if not row:
            cur.execute(
                "update documents set explains_document_id = %s where source_id = %s and external_id = %s and explains_document_id is null",
                (law_id, DZ_SOURCE_ID, "dz-%s/%s" % (cislo, rok)),
            )
            return 0
        doc_id = row[0]
        for i, part in enumerate(parts):
            heading = "Duvodova zprava" if i == 0 else "Duvodova zprava (pokracovani %d)" % (i + 1)
            cur.execute(
                "insert into chunks (id, document_id, chunk_index, heading, content) values (gen_random_uuid(), %s, %s, %s, %s) "
                "on conflict (document_id, chunk_index) do nothing",
                (doc_id, i, heading, part),
            )
        return len(parts)


def process_law(conn, law):
    law_id, cislo, rok = law
    hist = psp.find_historie_link(str(cislo), str(rok))
    if not hist:
        mark_checked(conn, law_id, "not_found")
        return "not_found"
    o, t = hist
    idd = psp.find_pdf_idd(o, t)
    if not idd:
        mark_checked(conn, law_id, "not_found")
        return "not_found"
    tiskt_url = "%s?o=%s&ct=%s&ct1=0" % (psp.TISKT_URL, o, t)
    pdf_r = psp.psp_get(psp.PDF_URL, params={"idd": idd, "pdf": "1"}, timeout=90, retries=0)
    if not pdf_r.ok:
        mark_checked(conn, law_id, "not_found")
        return "not_found"
    text = psp.extract_duvodova_zprava(pdf_r.content)
    if not text:
        mark_checked(conn, law_id, "not_found")
        return "not_found"
    parts = psp.split_into_chunks(text)
    if not parts:
        mark_checked(conn, law_id, "not_found")
        return "not_found"
    n = save_dz(conn, law_id, cislo, rok, tiskt_url, parts)
    mark_checked(conn, law_id, "ok")
    return "saved:%d" % n


def fetch_phase(shards):
    fetch_deadline = FETCH_SHARE * TIME_BUDGET_SECONDS
    queues = []
    for name, conn in shards:
        cands = get_candidates(conn)
        log("%s: kandidatu (zakonu bez duvodove zpravy, nedavno nezkoumanych): %d" % (name, len(cands)))
        queues.append([(name, conn, c) for c in cands])
    # round-robin mezi shardy, ať jeden shard nespotrebuje cely rozpocet
    order = []
    i = 0
    while any(queues):
        q = queues[i % len(queues)]
        if q:
            order.append(q.pop(0))
        i += 1
    saved_docs = saved_chunks = not_found = errors = attempted = 0
    for name, conn, law in order:
        if saved_docs >= MAX_ITEMS or attempted >= MAX_ATTEMPTS:
            break
        if time.time() - START > fetch_deadline:
            log("Casovy rozpocet pro hledani vycerpan, prechazim na embedding.")
            break
        attempted += 1
        try:
            res = process_law(conn, law)
        except psycopg2.Error as e:
            log("CHYBA DB (%s): %s" % (name, e))
            _STATE["had_errors"] = True
            errors += 1
            continue
        except Exception as e:
            log("WARN: %s/%s selhalo: %s" % (law[1], law[2], str(e)[:150]))
            try:
                mark_checked(conn, law[0], "error")
            except Exception:
                pass
            errors += 1
            continue
        if res.startswith("saved:"):
            saved_docs += 1
            saved_chunks += int(res.split(":")[1])
            log("ULOZENO: %s/%s (%s) -> %s chunku" % (law[1], law[2], name, res.split(":")[1]))
        else:
            not_found += 1
    log("Hledani hotovo: nove zpravy %d (chunku %d), nenalezeno %d, chyb %d, zkouseno %d" % (saved_docs, saved_chunks, not_found, errors, attempted))
    return saved_docs, saved_chunks


class QuotaExhausted(Exception):
    pass


_POOL = {"idx": 0}


def embed_text(text, key, retries=3):
    for attempt in range(retries):
        resp = requests.post(
            "https://generativelanguage.googleapis.com/v1beta/models/%s:embedContent" % EMBED_MODEL,
            headers={"Content-Type": "application/json", "x-goog-api-key": key},
            json={
                "content": {"parts": [{"text": text[:8000]}]},
                "taskType": "RETRIEVAL_DOCUMENT",
                "outputDimensionality": EMBED_DIM,
            },
            timeout=30,
        )
        if resp.status_code == 429:
            if attempt == retries - 1:
                raise QuotaExhausted()
            time.sleep(5 * (attempt + 1))
            continue
        resp.raise_for_status()
        return resp.json().get("embedding", {}).get("values")
    return None


def embed_with_pool(text):
    while True:
        try:
            return embed_text(text, GEMINI_API_KEY_POOL[_POOL["idx"]])
        except QuotaExhausted:
            if _POOL["idx"] + 1 >= len(GEMINI_API_KEY_POOL):
                raise
            _POOL["idx"] += 1
            log("INFO: klic #%d vycerpan (429), prepinam na dalsi klic z poolu" % _POOL["idx"])


def embed_phase(shards):
    if not GEMINI_API_KEY_POOL:
        log("VAROVANI: GEMINI_API_KEY_POOL je prazdny, embedding preskakuji")
        return 0
    embedded = 0
    for name, conn in shards:
        while time_left() > 30:
            with conn.cursor() as cur:
                cur.execute(
                    "select c.id, c.document_id, c.content from chunks c join documents d on d.id = c.document_id "
                    "where d.doc_type = 'duvodova_zprava' and c.embedding is null "
                    "order by c.created_at asc limit 20"
                )
                rows = cur.fetchall()
            if not rows:
                break
            doc_ids = set()
            for chunk_id, doc_id, content in rows:
                if time_left() <= 0:
                    break
                try:
                    vec = embed_with_pool(content)
                except QuotaExhausted:
                    log("INFO: vsechny klice z poolu maji vycerpany limit (429) - zbytek se dopocita pristim behem")
                    log("Embedding hotovo: %d chunku" % embedded)
                    return embedded
                except Exception as e:
                    log("WARN: embed selhal pro %s: %s" % (chunk_id, str(e)[:150]))
                    _STATE["had_errors"] = True
                    continue
                if not vec:
                    continue
                vec_str = "[" + ",".join("%.8f" % x for x in vec) + "]"
                with conn.cursor() as cur:
                    cur.execute("update chunks set embedding = %s::vector where id = %s", (vec_str, chunk_id))
                doc_ids.add(doc_id)
                embedded += 1
            if doc_ids:
                with conn.cursor() as cur:
                    cur.execute(
                        "update documents d set has_pending_chunks = exists "
                        "(select 1 from chunks c where c.document_id = d.id and c.embedding is null) "
                        "where d.id = any(%s::uuid[])",
                        (list(doc_ids),),
                    )
    log("Embedding hotovo: %d chunku" % embedded)
    return embedded


def report(shards):
    tot_docs = tot_chunks = tot_emb = 0
    for name, conn in shards:
        with conn.cursor() as cur:
            cur.execute(
                "select count(distinct d.id), count(c.id), count(c.embedding) from documents d "
                "left join chunks c on c.document_id = d.id where d.doc_type = 'duvodova_zprava'"
            )
            docs, chunks, emb = cur.fetchone()
        tot_docs += docs
        tot_chunks += chunks
        tot_emb += emb
    log("STAV duvodovych zprav (reshardy): dokumentu %d, chunku %d, embedovano %d" % (tot_docs, tot_chunks, tot_emb))


def main():
    log("=== Duvodove zpravy -> Neon (psp.cz) + embedding z poolu: start ===")
    shards = open_shards()
    if not shards:
        log("Zadny shard neni dostupny.")
        sys.exit(1)
    try:
        fetch_phase(shards)
        embed_phase(shards)
        try:
            report(open_shards())
        except Exception as e:
            log("INFO: zaverecny report se nepodaril (neovlivnuje data): %s" % str(e)[:150])
    finally:
        for _, conn in shards:
            try:
                conn.close()
            except Exception:
                pass
    if _STATE["had_errors"]:
        log("=== SELHANI: behem behu doslo k alespon jedne skutecne chybe, viz log vyse ===")
        sys.exit(1)


if __name__ == "__main__":
    main()
