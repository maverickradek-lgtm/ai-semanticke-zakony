"""
FAZE A: hromadny import SYROVEHO TEXTU vsech aktualne platnych ceskych
pravnich predpisu (zakony, ustavni zakony, vyhlasky, narizeni vlady,
opatreni, historicke dekrety prezidenta republiky - vse, co e-Sbirka eviduje
jako typ "pravni predpis" a NENI zruseno/jiz neucinne) z otevrenych dat
e-Sbirky do Supabase (documents + chunks).

DULEZITE: tato faze NEPOCITA embeddingy (to dela az sync_esbirka_embed.py na
denni bazi, protoze bezplatny Gemini klic ma denni limit poctu volani).
Radky v "chunks" se tedy ukladaji s embedding = NULL a doplni se pozdeji -
diky tomu se text objevi v databazi rychle, bez cekani na embedding limit.

Zdroj: https://opendata.eselpoint.gov.cz/datove-sady-esbirka/
Zadna registrace/API klic neni potreba - jde o volne dostupna otevrena data.
"""

import bisect
import gzip
import json
import os
import re
import sys
import tempfile
import time
from datetime import date
from http.client import IncompleteRead as HTTPIncompleteRead

import ijson
import requests
from requests.exceptions import ChunkedEncodingError
from urllib3.exceptions import IncompleteRead as Urllib3IncompleteRead
from urllib3.exceptions import ProtocolError

BASE = "https://opendata.eselpoint.gov.cz/datove-sady-esbirka"
SUPABASE_URL = os.environ["SUPABASE_URL"].rstrip("/")
SERVICE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"]

# Bezpecnostni pojistka proti patologickym pripadum (mel by byt vzdy vyssi
# nez realny pocet paragrafu i u nejvetsich zakoniku)
# Obcansky zakonik ma pres 3 100 paragrafu; s limitem 3000 v nem chybely § 2974 az 3081.
MAX_SECTIONS_PER_ACT = int(os.environ.get("MAX_SECTIONS_PER_ACT", "6000"))

# cis-esb-podtyp-pravni-akt-polozka -> nas doc_type
SUBTYPE_TO_DOCTYPE = {
    "ZAKON": "zakon",
    "ZAKONUST": "zakon",      # ustavni zakon
    "VYHLASKA": "vyhlaska",
    "NARIZENI": "narizeni",
    "OPATRSEN": "opatreni",
    "DEKRET": "dekret",
    "DEKRETUST": "dekret",
}

SESSION = requests.Session()

_NETWORK_ERRORS = (
    HTTPIncompleteRead,
    Urllib3IncompleteRead,
    ProtocolError,
    ChunkedEncodingError,
    requests.exceptions.ConnectionError,
    requests.exceptions.ReadTimeout,
)

def log(*a):
    print(*a, flush=True)

def _with_retry(fn, max_retries=3, label="Operace"):
    """Spusti fn(), pri sitovych chybach opakuje s exponential backoff."""
    for attempt in range(max_retries):
        try:
            return fn()
        except _NETWORK_ERRORS as e:
            if attempt == max_retries - 1:
                raise
            wait = 30 * (attempt + 1)
            log(f"{label} prerusena (pokus {attempt + 1}/{max_retries}), cekam {wait}s: {e}")
            time.sleep(wait)

def _download_with_resume(url, tmp_path, max_retries=50):
    """Stahne soubor do tmp_path s podporou resume pres HTTP Range requests.
    Pri preruseni TCP spojeni pokracuje od mista kde skoncil, ne od zacatku.
    Vhodne pro velke soubory (napr. 003PravniAktZneniFragment.json.gz ~ 1.16 GB)
    kde server opendata.eselpoint.gov.cz prerusuji spojeni po 5-30 MB."""
    for attempt in range(max_retries):
        existing_size = os.path.getsize(tmp_path) if os.path.exists(tmp_path) else 0
        headers = {}
        if existing_size > 0:
            headers['Range'] = f'bytes={existing_size}-'
            log(f'  Resume od {existing_size:,} B (pokus {attempt + 1}/{max_retries})')

        try:
            with SESSION.get(url, headers=headers, stream=True, timeout=1800) as r:
                if r.status_code == 416:
                    # Range Not Satisfiable - soubor je uz kompletni
                    log(f'  Status 416: soubor je kompletni ({os.path.getsize(tmp_path):,} B)')
                    return

                # Radek 2026-12-13: 5xx (napr. 504 Gateway Time-out) je docasna chyba serveru - opakujeme
                if r.status_code >= 500:
                    raise requests.exceptions.ConnectionError(f"HTTP {r.status_code}")
                r.raise_for_status()

                # Zjisti celkovou velikost souboru
                content_range = r.headers.get('Content-Range', '')
                total = None
                if content_range:
                    try:
                        total = int(content_range.split('/')[-1])
                    except (ValueError, IndexError):
                        pass
                elif 'Content-Length' in r.headers:
                    total = existing_size + int(r.headers['Content-Length'])

                mode = 'ab' if existing_size > 0 else 'wb'
                with open(tmp_path, mode) as f:
                    for chunk in r.iter_content(chunk_size=512 * 1024):  # 512 KB chunks
                        if chunk:
                            f.write(chunk)

                current_size = os.path.getsize(tmp_path)
                if total is None or current_size >= total:
                    log(f'  Stazeno kompletne: {current_size:,} B')
                    return
                else:
                    log(f'  Preruseno na {current_size:,}/{total:,} B, zkousim znovu...')

        except _NETWORK_ERRORS as e:
            current_size = os.path.getsize(tmp_path) if os.path.exists(tmp_path) else 0
            log(f'  Chyba na {current_size:,} B: {e}, zkousim znovu...')
            time.sleep(5)
            continue

    raise RuntimeError(f"Nepodarilo se stahnout {url} po {max_retries} pokusech")


def fetch_gunzip_stream(path):
    """Stahne .gz soubor s podporou resume a vrati dekomprimovany stream.

    Soubor se nejprve cely stahne do docasneho souboru s podporou HTTP Range
    requests (pri preruseni pokracuje od mista kde skoncil), pak se otevr
    jako gzip stream pro ijson. Docasny soubor je okamzite unlinkovany -
    na Linuxu data zustavaji dostupna pres file descriptor az do zavreni.
    """
    url = f"{BASE}/{path}"
    log(f"-> stahuji {url}")

    tmp_fd, tmp_path = tempfile.mkstemp(suffix='.gz.part')
    os.close(tmp_fd)

    try:
        _download_with_resume(url, tmp_path)
        gz = gzip.open(tmp_path, 'rb')
        # Unlink ihned po otevreni - na Linuxu data zustavaji dostupna
        # pres file descriptor i po unlink (data se uvolni az pri zavreni fd)
        os.unlink(tmp_path)
        return gz
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def find_valid_citace():
    """Nacte 006PravniAktMetadata a vrati mnozinu citaci aktualne platnych
    pravnich predpisu (typ PRAVPRED, neni zruseno, ucinnost nekonci v
    minulosti) spolu s jejich podtypem pro urceni doc_type."""
    stream = fetch_gunzip_stream("006PravniAktMetadata.json.gz")
    today = date.today().isoformat()
    valid = {}
    count = 0
    for item in ijson.items(stream, "položky.item"):
        count += 1
        if count % 10000 == 0:
            log(f"  ...prosel {count} zaznamu metadat")
        if item.get("cis-esb-typ-právní-akt-položka") != "PRAVPRED":
            continue
        if item.get("metadata-datum-zrušení"):
            continue
        ucinnost_do = item.get("metadata-datum-účinnosti-do")
        if ucinnost_do and ucinnost_do <= today:
            continue
        cit = item.get("akt-citace") or item.get("metadata-citace")
        if not cit:
            continue
        subtype = item.get("cis-esb-podtyp-právní-akt-položka")
        valid[cit] = {
            "doc_type": SUBTYPE_TO_DOCTYPE.get(subtype, "jiny_predpis"),
            "title": item.get("metadata-název") or item.get("akt-název-vyhlášený") or cit,
        }
    log(f"Nalezeno {len(valid)} aktualne platnych pravnich predpisu (z {count} zaznamu historie)")
    return valid

def find_acts(valid_citace):
    """Jeden prochod 002PravniAkt - pro kazdou platnou citaci najde IRI
    aktualniho zneni (potreba pro napojeni na 003/004)."""
    stream = fetch_gunzip_stream("002PravniAkt.json.gz")
    wanted = set(valid_citace.keys())
    found = {}
    count = 0
    for item in ijson.items(stream, "položky.item"):
        count += 1
        if count % 10000 == 0:
            log(f"  ...prosel {count} zaznamu katalogu aktu")
        cit = item.get("akt-citace")
        if cit in wanted:
            found[cit] = item
            wanted.discard(cit)
            if not wanted:
                break
    log(f"Sparovano {len(found)} z {len(valid_citace)} platnych predpisu s katalogem aktu")
    return found

def current_version_iri(act):
    posledni = act.get("právní-akt-znění-poslední") or {}
    return posledni.get("iri")


def load_effective_versions():
    """Radek 2026-12-13: 'znění-poslední' z 002 muze byt BUDOUCI znění (ucinne az
    v budoucnu, napr. 89/2012 -> 2027-01-01). Z 001PravniAktZneni proto
    sestavime mapu: zakladni IRI aktu -> nejnovejsi datum verze s ucinnosti <= dnes
    (datum verze je posledni cast IRI). Pri selhani vraci prazdnou mapu."""
    today = date.today().isoformat()
    best = {}
    try:
        stream = fetch_gunzip_stream("001PravniAktZneni.json.gz")
        n = 0
        for item in ijson.items(stream, "položky.item"):
            iri = item.get("iri") or ""
            m = re.match(r"^(.*)/(\d{4}-\d{2}-\d{2})$", iri)
            if not m:
                continue
            n += 1
            base, d = m.group(1), m.group(2)
            if d <= today and d > best.get(base, ""):
                best[base] = d
        log(f"Verze ucinne k dnesku: nacteno {n} verzi, {len(best)} predpisu")
    except Exception as e:
        log(f"! 001PravniAktZneni nelze nacist ({e}), pouziji znění-poslední")
        return {}
    return best


def effective_version_iri(act, best):
    """IRI zneni ucinneho k dnesku (misto budouciho 'znění-poslední')."""
    vi = current_version_iri(act)
    if not vi:
        return vi
    m = re.match(r"^(.*)/(\d{4}-\d{2}-\d{2})$", vi)
    if not m:
        return vi
    base, d = m.group(1), m.group(2)
    if d <= date.today().isoformat():
        return vi
    eff = best.get(base)
    if eff:
        log(f"  budouci zneni {vi} -> pouzivam ucinne {base}/{eff}")
        return f"{base}/{eff}"
    return vi


def appendix_heading(iri):
    """'.../prilohy/priloha_2a' -> 'Příloha č. 2a'; None, kdyz nejde o korenovy uzel prilohy."""
    m = re.search(r"/prilohy/priloha(?:_([0-9a-z]+))?$", iri)
    if not m:
        return None
    return "Příloha č. " + m.group(1) if m.group(1) else "Příloha"


def split_appendix(content, part_chars=6000):
    """Nejvys 3 useky - vic se stejnym nadpisem ai-query nesparuje (viz versions.ts)."""
    size = max(part_chars, -(-len(content) // 3) + 200)
    parts, rest = [], content
    while len(rest) > size:
        cut = rest.rfind(" ", 0, size + 1)
        at = cut if cut > size - 200 else size
        parts.append(rest[:at].strip())
        rest = rest[at:].strip()
    if rest:
        parts.append(rest)
    return parts


def scan_version_fragments(version_iris, appendix_versions=()):
    """JEDEN prochod souborem 003 pro VSECHNY pozadovane verze najednou.
    U verzi v appendix_versions se jako samostatne uzly pridaji i prilohy."""
    stream = fetch_gunzip_stream("003PravniAktZneniFragment.json.gz")
    sorted_versions = sorted(version_iris)  # Serazene verze pro binarni vyhledavani

    section_nodes = {v: [] for v in version_iris}
    all_fragments = {v: [] for v in version_iris}

    count = 0
    for item in ijson.items(stream, "položky.item"):
        count += 1
        if count % 1_000_000 == 0:
            log(f"  ...prosel {count} zaznamu 003")
        iri = item.get("iri", "")
        if not iri:
            continue

        # O(log n) binarni vyhledavani misto O(n) linearniho pruchodu
        idx = bisect.bisect_right(sorted_versions, iri) - 1
        if idx < 0:
            continue
        v = sorted_versions[idx]
        if not iri.startswith(v + "/"):
            continue

        # Nalezena shoda - zpracuj zaznam
        frag_ref = (item.get("pr\u00e1vn\u00ed-akt-fragment") or {}).get("fragment-id")
        hierarchie_hex = item.get("zn\u011bn\u00ed-fragment-hierarchie-hex") or ""
        if frag_ref is not None:
            all_fragments[v].append({
                "iri": iri,
                "fragment_id": frag_ref,
                "hierarchie_hex": hierarchie_hex,
            })
        if v in appendix_versions and appendix_heading(iri):
            section_nodes[v].append({
                "iri": iri,
                "citace": appendix_heading(iri),
                "hierarchie_hex": hierarchie_hex,
            })
            continue
        cit = item.get("zn\u011bn\u00ed-fragment-citace")
        if cit and re.fullmatch(
            # Radek 2026-09-22: puvodne jen "§ N" (paragrafy konsolidovanych
            # predpisu) - novelizacni zakony (Cl. I, Cl. II...) tak nikdy
            # nedostaly zadny section_node a vysly s 0 chunky, i kdyz text
            # v e-Sbirce realne existuje (viz 72/2025 Sb.). Cl.-uzly overeny
            # pres portal e-sbirka.gov.cz (kodTypuFragmentu="Clanek",
            # zkracenaCitace "Cl. 1"/"Cl. 2"...) - pripojen i rimsky format
            # pro jistotu, kdyby se v bulk datech lisil od portalu.
            # 2026-12-31: pismen za cislem muze byt vic (§ 35ba, § 110zzb) - s [a-z]?
            # se takove paragrafy tise zahazovaly.
            r"§\s*\d+[a-z]*|[Čč]l\.\s*\d+[a-z]?|[Čč]l\.\s*[IVXLCDM]+[a-z]?",
            cit.strip(),
        ):
            section_nodes[v].append({
                "iri": iri,
                "citace": cit,
                "hierarchie_hex": hierarchie_hex,
            })

    for v in version_iris:
        section_nodes[v].sort(key=lambda n: n["hierarchie_hex"])
        all_fragments[v].sort(key=lambda f: f["hierarchie_hex"])

    return section_nodes, all_fragments
def group_descendants(section_nodes, all_fragments):
    by_section = {}
    for node in section_nodes:
        node_iri = node["iri"]
        prefix = node_iri + "/"
        descendants = [
            f["fragment_id"] for f in all_fragments
            if f["iri"] == node_iri or f["iri"].startswith(prefix)
        ]
        by_section[node_iri] = descendants
    return by_section

def fetch_fragment_texts(all_fragment_ids):
    wanted = set(all_fragment_ids)
    log(f"-> hledam text pro {len(wanted)} fragmentu ve 004PravniAktFragment (1 prochod)")
    stream = fetch_gunzip_stream("004PravniAktFragment.json.gz")
    texts = {}
    count = 0
    for item in ijson.items(stream, "položky.item"):
        count += 1
        if count % 1000000 == 0:
            log(f"  ...prosel {count} zaznamu 004")
        fid = item.get("fragment-id")
        if fid in wanted:
            t = item.get("fragment-text")
            if t:
                texts[fid] = t
            wanted.discard(fid)
            if not wanted:
                break
    return texts

def supabase_upsert(table, rows, on_conflict):
    if not rows:
        return []
    for attempt in range(5):
        r = SESSION.post(
            f"{SUPABASE_URL}/rest/v1/{table}?on_conflict={on_conflict}",
            headers={
                "apikey": SERVICE_KEY,
                "Authorization": f"Bearer {SERVICE_KEY}",
                "Content-Type": "application/json",
                "Prefer": "resolution=merge-duplicates,return=representation",
            },
            json=rows,
            timeout=120,
        )
        if r.status_code >= 500:
            wait = 10 * (attempt + 1)
            log(f"   supabase_upsert chyba {r.status_code}, cekam {wait}s a zkusim znovu...")
            time.sleep(wait)
            continue
        if not r.ok:
            log("Supabase chyba:", r.status_code, r.text[:500])
            r.raise_for_status()
        return r.json()
    log("   supabase_upsert selhalo po 5 pokusech (opakovane 5xx), vzdavam se...")
    raise RuntimeError(f"supabase_upsert({table}) selhalo po 5 pokusech na opakovane 5xx chyby")

def get_or_create_source():
    rows = supabase_upsert(
        "sources",
        [{"code": "esbirka", "name": "e-Sbirka", "base_url": "https://opendata.eselpoint.gov.cz"}],
        on_conflict="code",
    )
    return rows[0]["id"]

def get_existing_version_iris(source_id):
    # Mapa external_id -> naposledy ulozene version_iri, aby slo poznat,
    # ktere predpisy se OD MINULEHO BEHU vubec zmenily - u nezmenenych se
    # pak preskakuje prekopirovani useku a hlavne reset embedding=NULL,
    # ktery by jinak kazdy tyden zbytecne zahodil uz hotovy embedding.
    result = {}
    offset = 0
    page = 1000
    while True:
        r = SESSION.get(
            f"{SUPABASE_URL}/rest/v1/documents",
            headers={
                "apikey": SERVICE_KEY,
                "Authorization": f"Bearer {SERVICE_KEY}",
            },
            params={
                "select": "external_id,version_iri",
                "source_id": f"eq.{source_id}",
                "limit": page,
                "offset": offset,
            },
            timeout=60,
        )
        r.raise_for_status()
        rows = r.json()
        for row in rows:
            if row.get("external_id"):
                result[row["external_id"]] = row.get("version_iri")
        if len(rows) < page:
            break
        offset += page
    return result


def fetch_current_document(source_id, external_id):
    r = SESSION.get(
        f"{SUPABASE_URL}/rest/v1/documents",
        headers={
            "apikey": SERVICE_KEY,
            "Authorization": f"Bearer {SERVICE_KEY}",
        },
        params={
            "select": "id,external_id,doc_type,title,issuer,url,version_iri",
            "source_id": f"eq.{source_id}",
            "external_id": f"eq.{external_id}",
            "limit": 1,
        },
        timeout=60,
    )
    r.raise_for_status()
    rows = r.json()
    return rows[0] if rows else None


def fetch_chunks_for_document(document_id):
    result = []
    offset = 0
    page = 1000
    while True:
        r = SESSION.get(
            f"{SUPABASE_URL}/rest/v1/chunks",
            headers={
                "apikey": SERVICE_KEY,
                "Authorization": f"Bearer {SERVICE_KEY}",
            },
            params={
                "select": "chunk_index,heading,content,embedding",
                "document_id": f"eq.{document_id}",
                "order": "chunk_index.asc",
                "limit": page,
                "offset": offset,
            },
            timeout=60,
        )
        r.raise_for_status()
        rows = r.json()
        result.extend(rows)
        if len(rows) < page:
            break
        offset += page
    return result


def delete_chunks(document_id):
    r = SESSION.delete(
        f"{SUPABASE_URL}/rest/v1/chunks",
        headers={
            "apikey": SERVICE_KEY,
            "Authorization": f"Bearer {SERVICE_KEY}",
        },
        params={"document_id": f"eq.{document_id}"},
        timeout=60,
    )
    if not r.ok:
        log("Supabase chyba (delete chunks):", r.status_code, r.text[:500])
        r.raise_for_status()


def parse_embedding(raw):
    # PostgREST vraci pgvector sloupec jako retezec "[0.1,0.2,...]" misto
    # JSON pole - pred znovu-ulozenim je potreba prevest zpet na seznam cisel.
    if raw is None:
        return None
    if isinstance(raw, list):
        return raw
    s = str(raw).strip()
    if s.startswith("[") and s.endswith("]"):
        s = s[1:-1]
    if not s:
        return None
    return [float(x) for x in s.split(",")]


def archive_old_version(source_id, old_doc):
    # Ulozi predchozi (jiz neaktualni) zneni predpisu jako samostatny
    # "historicky" zaznam se zachovanymi embeddingy - diky tomu se pri
    # zmene predpisu nic nemusi znovu embeddingovat a chatbot muze v
    # budoucnu rozlisovat stare a nove zneni.
    old_chunks = fetch_chunks_for_document(old_doc["id"])
    if not old_chunks:
        return

    version_suffix = (old_doc.get("version_iri") or "")[-40:]
    archived_external_id = f'{old_doc["external_id"]}#hist-{version_suffix}'

    hist_docs = supabase_upsert(
        "documents",
        [{
            "source_id": source_id,
            "external_id": archived_external_id,
            "doc_type": old_doc["doc_type"],
            "title": old_doc["title"],
            "issuer": old_doc.get("issuer"),
            "url": old_doc.get("url"),
            "status": "historicky",
            "version_iri": old_doc.get("version_iri"),
            "is_current": False,
            "valid_until": date.today().isoformat(),
            "superseded_by": old_doc["id"],
        }],
        on_conflict="source_id,external_id",
    )
    hist_document_id = hist_docs[0]["id"]

    hist_chunk_rows = [{
        "document_id": hist_document_id,
        "chunk_index": c["chunk_index"],
        "heading": c.get("heading"),
        "content": c.get("content"),
        "embedding": parse_embedding(c.get("embedding")),
    } for c in old_chunks]

    if hist_chunk_rows:
        supabase_upsert("chunks", hist_chunk_rows, on_conflict="document_id,chunk_index")

    return old_chunks

def main():
    log("=== Sync e-Sbirka TEXT (faze A): start ===")
    source_id = get_or_create_source()

    valid_citace = _with_retry(find_valid_citace, label="Nacteni metadat (006)")
    if not valid_citace:
        log("Nic k zpracovani, konec.")
        return
    acts = _with_retry(lambda: find_acts(valid_citace), label="Nacteni katalogu aktu (002)")
    if not acts:
        log("Nic k zpracovani, konec.")
        return

    version_iri_by_citace = {}
    for citace, act in acts.items():
        vi = current_version_iri(act)
        if vi:
            version_iri_by_citace[citace] = vi
        else:
            log(f"! {citace}: nenalezena aktualni verze, preskakuji")

    existing_version_iris = get_existing_version_iris(source_id)
    unchanged = 0
    for citace in list(version_iri_by_citace.keys()):
        if existing_version_iris.get(citace) == version_iri_by_citace[citace]:
            del version_iri_by_citace[citace]
            unchanged += 1
    log(f"Beze zmeny od minuleho behu (preskakuji): {unchanged}, ke zpracovani: {len(version_iri_by_citace)}")
    if not version_iri_by_citace:
        log("Nic se od minuleho behu nezmenilo, konec.")
        return

    version_iris = list(version_iri_by_citace.values())
    log(f"-> jeden prochod 003 pro {len(version_iris)} verzi soucasne")
    section_nodes_by_version, all_fragments_by_version = _with_retry(
        lambda: scan_version_fragments(version_iris), label="Skenovani fragmentu verzi (003)"
    )

    for v in section_nodes_by_version:
        total = len(section_nodes_by_version[v])
        if total > MAX_SECTIONS_PER_ACT:
            log(f"  ! verze {v}: {total} paragrafu presahuje pojistku {MAX_SECTIONS_PER_ACT}, oriznuto")
            section_nodes_by_version[v] = section_nodes_by_version[v][:MAX_SECTIONS_PER_ACT]

    by_section_by_version = {}
    all_needed_fragment_ids = set()
    for v in version_iris:
        by_section = group_descendants(section_nodes_by_version[v], all_fragments_by_version[v])
        by_section_by_version[v] = by_section
        for ids in by_section.values():
            all_needed_fragment_ids.update(ids)

    texts_by_id = _with_retry(
        lambda: fetch_fragment_texts(all_needed_fragment_ids),
        label="Nacteni textu fragmentu (004)"
    )

    done = 0
    archived = 0
    for citace, version_iri in version_iri_by_citace.items():
        act = acts[citace]
        meta = valid_citace[citace]
        title = meta["title"]
        doc_url = ("https://e-sbirka.cz" + version_iri.split("esel-esb:eli/cz")[-1]
                   if "eli/cz" in version_iri else None)

        is_update = citace in existing_version_iris
        old_chunks_by_key = {}
        if is_update:
            old_doc = fetch_current_document(source_id, citace)
            if old_doc:
                old_chunks = archive_old_version(source_id, old_doc)
                archived += 1
                for oc in (old_chunks or []):
                    if oc.get("embedding") is not None:
                        old_chunks_by_key[(oc.get("heading"), oc.get("content"))] = oc["embedding"]

        docs = supabase_upsert(
            "documents",
            [{
                "source_id": source_id,
                "external_id": citace,
                "doc_type": meta["doc_type"],
                "title": title,
                "issuer": "Sbírka zákonů",
                "url": doc_url,
                "status": "platny",
                "version_iri": version_iri,
                "is_current": True,
            }],
            on_conflict="source_id,external_id",
        )
        document_id = docs[0]["id"]

        if is_update:
            delete_chunks(document_id)

        section_nodes = section_nodes_by_version[version_iri]
        by_section = by_section_by_version[version_iri]

        chunk_rows = []
        for idx, node in enumerate(section_nodes):
            frag_ids = by_section.get(node["iri"], [])
            parts = [texts_by_id[fid] for fid in frag_ids if fid in texts_by_id]
            content = " ".join(parts).strip()
            if not content:
                continue
            chunk_rows.append({
                "document_id": document_id,
                "chunk_index": idx,
                "heading": node["citace"],
                "content": content,
                "embedding": old_chunks_by_key.get((node["citace"], content)),
            })

        if chunk_rows:
            supabase_upsert("chunks", chunk_rows, on_conflict="document_id,chunk_index")

        done += 1
        if done % 200 == 0:
            log(f"  ...zpracovano {done}/{len(version_iri_by_citace)} predpisu")

    log(f"=== Sync e-Sbirka TEXT: hotovo, zpracovano {done} predpisu (z toho archivovano puvodnich zneni: {archived}) ===")

if __name__ == "__main__":
    main()
