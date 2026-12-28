import type { CtxItem } from "./index.ts";
import type { RunSql } from "./versions.ts";

// --- Skladba kontextu (2026-12-28) ---
// Duvodove zpravy casto obsadily vic nez polovinu z 20 mist a vytlacily samotny
// paragraf (§ 16 zakona 586/1992 skoncil u dotazu na 23% sazbu na 21. miste).
const MAX_EXPLANATORY = 4;
const isExplanatory = (m: { doc_type: string }) => m.doc_type === "duvodova_zprava";

// Vstup je serazeny podle podobnosti. K dotazu k datu se vyradi duvodove zpravy
// k predpisum vydanym az po roce, na ktery se uzivatel pta.
export function pickTop<T extends { doc_type: string; doc_title: string }>(
  sorted: T[], limit: number, query: string, docTypes: string[] | null | undefined, asOfDate: string | null,
): T[] {
  const wantsExplanatory = /d[uů]vodov\p{L}*\s+zpr[aá]v/iu.test(query) || !!docTypes?.includes("duvodova_zprava");
  const maxExplanatory = wantsExplanatory ? limit : MAX_EXPLANATORY;
  const out: T[] = [];
  let explanatory = 0;
  for (const m of sorted) {
    if (out.length >= limit) break;
    if (isExplanatory(m)) {
      const year = m.doc_title.match(/\d+\/(\d{4})/)?.[1];
      if (asOfDate && year && year > asOfDate.slice(0, 4)) continue;
      if (explanatory >= maxExplanatory) continue;
      explanatory++;
    }
    out.push(m);
  }
  return out;
}

// --- Ustanoveni, na ktera nalezeny paragraf odkazuje ---
// Napr. § 19b zakona 219/2000 odkazuje na "§ 14 odst. 7", kde je odpoved.
// Text se bere ze STEJNEHO zneni predpisu, funguje proto i u dotazu k datu.
const MAX_LINK_SOURCES = 8;
const MAX_LINKED = 4;

// Kategorie ucetnich jednotek zakon pouziva bez odkazu na jejich vymezeni.
const DEFINITIONS = [{
  law: "563/1991 Sb.",
  used: /(?:mikro|mal\p{L}{1,3}|středn\p{L}{1,3}|velk\p{L}{1,3})\s+účetní(?:ch|mi?)?\s+jednot/iu,
  heading: "§ 1b",
}];

const REF_RE = /§\s*(\d+[a-z]?)(?![\p{L}\d])/gu;
const FOREIGN_LAW_RE =
  /^[^,;()§]{0,60}?(?:(?<!tohoto\s)zákona(?!\p{L})|zákoníku|zákoně|vyhlášky|nařízení|řádu(?!\p{L})|(?:právního\s+)?předpisu)/iu;

// Mezi odkazy "§ 5 odst. 1 a § 6 zakona o ..." patri urceni zakona ke vsem.
const JOINED_RE = /^\s*(?:(?:odst|písm|bod)\p{L}*\.?\s*[\p{L}\d]{1,3}\)?\s*)*(?:,|a|nebo|až|anebo)\s*$/u;

export function referencedHeadings(content: string): string[] {
  const refs = Array.from(content.matchAll(REF_RE));
  const out: string[] = [];
  let nextForeign = false;
  for (let i = refs.length - 1; i >= 0; i--) {
    const end = refs[i].index! + refs[i][0].length;
    const joined: boolean = i + 1 < refs.length && JOINED_RE.test(content.slice(end, refs[i + 1].index!));
    const foreign: boolean = FOREIGN_LAW_RE.test(content.slice(end, end + 120)) || (joined && nextForeign);
    if (!foreign) out.push(`§ ${refs[i][1]}`);
    nextForeign = foreign;
  }
  return Array.from(new Set(out.reverse()));
}

export async function linkedProvisions(runSql: RunSql, query: string, items: CtxItem[]): Promise<CtxItem[]> {
  const sources = items
    .filter((it) => it.shard && it.document_id && it.content && !isExplanatory(it) && !it.lexical)
    .slice(0, MAX_LINK_SOURCES);
  const present = new Set(items.map((it) => `${it.document_id}|${it.heading}`));
  const byShard = new Map<string, Map<string, { item: CtxItem; headings: Set<string>; defs: Set<string> }>>();
  for (const it of sources) {
    const defs = DEFINITIONS.filter((d) => d.law === it.law_base && d.used.test(it.content)).map((d) => d.heading);
    const headings = [...referencedHeadings(it.content), ...defs].filter((h) => !present.has(`${it.document_id}|${h}`));
    if (headings.length === 0) continue;
    const docs = byShard.get(it.shard!) ?? new Map();
    const entry = docs.get(it.document_id!) ?? { item: it, headings: new Set<string>(), defs: new Set<string>() };
    for (const h of headings) entry.headings.add(h);
    for (const h of defs) entry.defs.add(h);
    docs.set(it.document_id!, entry);
    byShard.set(it.shard!, docs);
  }

  const rows = (await Promise.all(Array.from(byShard, async ([shard, docs]) => {
    const headings = Array.from(new Set(Array.from(docs.values()).flatMap((d) => Array.from(d.headings))));
    // Poradi: kolik ruznych slov dotazu ustanoveni obsahuje, pak ts_rank.
    const found = await runSql(shard, (sql) => sql`
      with q as materialized (
        select array_agg(lexeme) as words, string_agg(lexeme, ' | ')::tsquery as o
        from unnest(to_tsvector('simple', cz_search_text(${query}::text)))
        where length(lexeme) >= 4 and lexeme ~ '^[[:alnum:]]+$'
      )
      select c.document_id::text as document_id, c.heading,
             string_agg(c.content, ' ' order by c.chunk_index) as content,
             max((select count(*) from unnest(q.words) w where c.search_tsv @@ w::tsquery))::int as hits,
             max(coalesce(ts_rank(c.search_tsv, q.o, 1), 0))::float as rank
      from q join chunks c on c.document_id = any(${Array.from(docs.keys())}::uuid[]) and c.heading = any(${headings}::text[])
      group by c.document_id, c.heading
    `);
    return found
      .filter((r) => r.content && docs.get(r.document_id)?.headings.has(r.heading))
      .map((r) => {
        const d = docs.get(r.document_id)!;
        return { ...r, source: d.item, isDef: d.defs.has(r.heading) };
      })
      .filter((r) => r.isDef || r.hits >= 2);
  }))).flat();

  return rows
    .sort((a, b) => Number(b.isDef) - Number(a.isDef) || b.hits - a.hits || b.rank - a.rank)
    .slice(0, MAX_LINKED)
    .map((r) => ({
      doc_title: r.source.doc_title, doc_url: r.source.doc_url, doc_type: r.source.doc_type, heading: r.heading,
      content: r.content, document_id: r.document_id, shard: r.source.shard, law_base: r.source.law_base,
      effective_from: r.source.effective_from,
    }));
}

// --- Proc Gemini neodpovedelo ---
// Jen HTTP stav a kod chyby. Text chyby se NEZAPISUJE, muze obsahovat klic.
export async function geminiFailure(step: string, res: Response | null): Promise<string> {
  let reason = "timeout";
  if (res) {
    const err = await res.clone().json().then((j: any) => j?.error, () => null);
    const code = typeof err?.status === "string" && /^[A-Z_]{1,40}$/.test(err.status) ? err.status : "";
    reason = `${res.status}${code ? " " + code : ""}`;
  }
  console.error(`gemini_failure step=${step} reason=${reason}`);
  return reason;
}

export function failureText(reason: string): string {
  if (reason.startsWith("429")) return "vyčerpaný limit požadavků Gemini, zkuste to prosím později";
  if (/^(400|401|403)/.test(reason)) return "Gemini odmítlo požadavek, zkontrolujte prosím svůj API klíč v nastavení";
  return "model neodpověděl nebo vypršel časový limit";
}
