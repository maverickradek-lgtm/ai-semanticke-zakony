import type { CtxItem, NsMatch } from "./index.ts";
import { lawBase, versionStart, type RunSql } from "./versions.ts";

// --- Hledani v zakonech: sirsi vyber + hledani podle slov (2026-12-25) ---
// Kolik useku vratit z jednoho shardu. S puvodnimi 5 se spravny paragraf casto
// nedostal ani mezi kandidaty (napr. § 30 zakona o ucetnictvi u inventurniho soupisu).
export const ZAKONY_PER_SHARD = 15;
// Vychozi hnsw.ef_search = 40 projde jen 40 kandidatu vcetne historickych zneni,
// ktera se pak odfiltruji. Nastaveni primo na funkci match_chunks v databazi se
// ztratilo pri jejim opetovnem vytvoreni, proto se urcuje u kazdeho dotazu.
const HNSW_EF_SEARCH = "200";
const LEXICAL_PER_SHARD = 6;
const LEXICAL_TOTAL = 6;
// Nektere useky (novely, prilohy) maji az 10 MB; takovy kontext Gemini odmitne.
const MAX_ITEM_CHARS = 20_000;
// Zruseny obchodni zakonik ma v databazi is_current = true; hledani podle slov
// ho nema pridavat, pokud se na nej uzivatel vyslovne nepta.
const REPEALED_LAWS = ["513/1991 Sb."];

// Hovorova slova, ktera zakon nepouziva (2026-12-31): bez pravniho pojmu se spravny
// paragraf nenajde (kauce = jistota § 2254 OZ, pes = zvire § 2258 OZ). Pojem se jen
// prida k hledanemu textu, do dotazu pro model nejde.
const LEGAL_TERMS: { word: RegExp; only?: RegExp; term: string }[] = [
  // V trestnim rizeni je kauce "peněžitá záruka", proto jen u najmu.
  { word: /(?<!\p{L})kauc\p{L}*/iu, only: /n[aá]j[eme]|pronaj|(?<!\p{L})byt/iu, term: "jistota" },
  { word: /(?<!\p{L})(?:pes|ps(?:a|i|y|ů|em|ovi|ech|ům)|kočk\p{L}*|koček)(?!\p{L})/iu, term: "chovat zvíře" },
  // § 25 zakona o ucetnictvi zna jen "bezúplatné nabytí", slovo dar v nem neni (2027-01-01).
  { word: /(?<!\p{L})(?:dar(?:em|u|y|ů|ům|ech)?|dar(?:ov[aá]|uj)\p{L}*|d[aá]r(?:ek|k\p{L}*))(?!\p{L})/iu, only: /(?<!\p{L})(?:[uú][cč]etn|[uú][cč]tov|[uú][cč]tuj|za[uú][cč]t)/iu, term: "bezúplatné nabytí, reprodukční pořizovací cena" },
];

export function searchText(query: string): string {
  const terms = LEGAL_TERMS
    .filter((t) => t.word.test(query) && (!t.only || t.only.test(query)))
    .map((t) => t.term);
  return terms.length > 0 ? `${query} (${terms.join(", ")})` : query;
}

export function matchChunksSql(sql: any, vecStr: string, matchCount: number): Promise<any[]> {
  return sql.begin("read only", async (tx: any) => {
    await tx`select set_config('hnsw.ef_search', ${HNSW_EF_SEARCH}, true)`;
    return await tx`
      select m.*, d.external_id, d.version_iri, d.valid_from::text as valid_from
      from match_chunks(${vecStr}::vector, ${matchCount}, 0.55, null::date) m
      join documents d on d.id = m.document_id
    `;
  });
}

// Hledani podle slov nad predpocitanym search_tsv (jen reshardy, stare shardy ho
// nemaji vyplneny). Najde i paragrafy bez embeddingu. similarity je skutecna
// podobnost vektoru; kdyz embedding chybi nebo neni k dispozici, je 0.
export async function lexicalSearch(
  runSql: RunSql, shards: string[], query: string, embedding: number[] | null,
): Promise<NsMatch[]> {
  const skip = /obchodn\p{L}* z[aá]kon[ií]k|513\s*\/\s*1991/iu.test(query) ? [] : REPEALED_LAWS;
  const vecStr = embedding ? `[${embedding.join(",")}]` : null;
  const rows = (await Promise.all(shards.map(async (shard) =>
    (await runSql(shard, (sql) => sql`
      with q as materialized (
        select (select string_agg(lexeme, ' | ')
                from unnest(to_tsvector('simple', cz_search_text(${query}::text)))
                where length(lexeme) >= 4 and lexeme ~ '^[[:alnum:]]+$')::tsquery as o
      )
      select c.document_id::text as document_id, c.heading, c.content, d.title, d.url, d.doc_type,
             d.external_id, d.version_iri, d.valid_from::text as valid_from,
             ts_rank(c.search_tsv, q.o, 1) as rank,
             coalesce(1 - (c.embedding <=> ${vecStr}::vector), 0)::float as similarity
      from q
      join chunks c on c.search_tsv @@ q.o
      join documents d on d.id = c.document_id
      where d.is_current = true and d.doc_type <> 'duvodova_zprava'
        and not (d.external_id = any(${skip}::text[]))
        and length(c.content) <= ${MAX_ITEM_CHARS}
      order by rank desc
      limit ${LEXICAL_PER_SHARD}
    `)).map((r) => ({ ...r, shard }))
  ))).flat();

  const seen = new Set<string>();
  const out: NsMatch[] = [];
  for (const r of rows.sort((a, b) => Number(b.rank) - Number(a.rank))) {
    // Predpis muze byt ve dvou reshardech zaroven (soucasna a budouci kopie).
    const key = `${lawBase(r.external_id)}|${r.heading}`;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push({
      doc_title: r.title, doc_url: r.url ?? null, doc_type: r.doc_type ?? "zakon", heading: r.heading,
      content: r.content ?? "", similarity: Number(r.similarity), document_id: r.document_id, shard: r.shard,
      law_base: lawBase(r.external_id), lexical: true,
      effective_from: versionStart({ valid_from: r.valid_from, version_iri: r.version_iri, url: r.url }),
    });
    if (out.length >= LEXICAL_TOTAL) break;
  }
  return out;
}

// Vysledky podle slov nic nevytlaci: pripoji se za vyber podle podobnosti.
export function appendLexical<T extends { doc_title: string; heading: string | null }>(top: T[], lexical: T[]): T[] {
  const have = new Set(top.map((m) => `${m.doc_title}|${m.heading ?? ""}`));
  return [...top, ...lexical.filter((m) => !have.has(`${m.doc_title}|${m.heading ?? ""}`))];
}

// --- Prilohy, na ktere nalezeny paragraf odkazuje (2026-12-26) ---
// Napr. sazba DPH je v § 47, ale seznam sluzeb v priloze. Priloha se bere z TEHOZ
// zneni predpisu jako paragraf, funguje proto i u dotazu k datu.
const MAX_APPENDICES = 4;

export function appendixHeadings(content: string): string[] {
  const out = new Set<string>();
  for (const m of content.matchAll(/přílo[hz]\p{L}*\s+č\.\s*(\d+[a-z]?(?:\s*(?:,|a|nebo)\s*\d+[a-z]?(?![\p{L}\d]))*)/giu)) {
    for (const n of m[1].match(/\d+[a-z]?/g) ?? []) out.add(`Příloha č. ${n}`);
  }
  return Array.from(out);
}

export async function linkedAppendices(runSql: RunSql, query: string, items: CtxItem[]): Promise<CtxItem[]> {
  const byShard = new Map<string, Map<string, { item: CtxItem; headings: Set<string> }>>();
  for (const it of items) {
    if (!it.shard || !it.document_id || it.doc_type === "duvodova_zprava") continue;
    const headings = appendixHeadings(it.content ?? "");
    if (headings.length === 0) continue;
    const docs = byShard.get(it.shard) ?? new Map();
    const entry = docs.get(it.document_id) ?? { item: it, headings: new Set<string>() };
    for (const h of headings) entry.headings.add(h);
    docs.set(it.document_id, entry);
    byShard.set(it.shard, docs);
  }
  const rows = (await Promise.all(Array.from(byShard, async ([shard, docs]) => {
    const headings = Array.from(new Set(Array.from(docs.values()).flatMap((d) => Array.from(d.headings))));
    const found = await runSql(shard, (sql) => sql`
      with q as materialized (
        select (select string_agg(lexeme, ' | ')
                from unnest(to_tsvector('simple', cz_search_text(${query}::text)))
                where length(lexeme) >= 4 and lexeme ~ '^[[:alnum:]]+$')::tsquery as o
      )
      select c.document_id::text as document_id, c.heading,
             string_agg(c.content, ' ' order by c.chunk_index) as content,
             max(ts_rank(c.search_tsv, q.o, 1)) as rank
      from q join chunks c on c.document_id = any(${Array.from(docs.keys())}::uuid[]) and c.heading = any(${headings}::text[])
      group by c.document_id, c.heading
      having bool_or(c.search_tsv @@ q.o)
    `);
    return found.filter((r) => docs.get(r.document_id)?.headings.has(r.heading))
      .map((r) => ({ ...r, source: docs.get(r.document_id)!.item }));
  }))).flat();
  return rows.sort((a, b) => Number(b.rank) - Number(a.rank)).slice(0, MAX_APPENDICES).map((r) => ({
    doc_title: r.source.doc_title, doc_url: r.source.doc_url, doc_type: r.source.doc_type, heading: r.heading,
    content: r.content, document_id: r.document_id, shard: r.source.shard, law_base: r.source.law_base,
    effective_from: r.source.effective_from,
  }));
}

// --- Cela priloha misto jedne casti (2026-12-31) ---
// Dlouha priloha je v databazi ve 2-3 usecich se stejnym nadpisem a deduplikace
// podle nazev+nadpis z nich necha jen jeden. U dotazu na bazen to byla cast s body
// 29 a dal, pravidlo pro bazen (bod 2) je ale v prvni. K vybrane casti se proto
// docte cela priloha ze stejneho zneni; kdyz by presahla limit, zustane jen cast.
export async function completeAppendices(runSql: RunSql, items: CtxItem[]): Promise<void> {
  const byShard = new Map<string, CtxItem[]>();
  for (const it of items) {
    if (!it.shard || !it.document_id || !/^Příloha/.test(it.heading ?? "") || it.doc_type === "duvodova_zprava") continue;
    byShard.set(it.shard, [...(byShard.get(it.shard) ?? []), it]);
  }
  await Promise.all(Array.from(byShard, async ([shard, list]) => {
    const rows = await runSql(shard, (sql) => sql`
      select document_id::text as document_id, heading, string_agg(content, ' ' order by chunk_index) as content
      from chunks
      where document_id = any(${list.map((it) => it.document_id!)}::uuid[]) and heading = any(${list.map((it) => it.heading!)}::text[])
      group by document_id, heading
      having sum(length(content)) <= ${MAX_ITEM_CHARS - 100}
    `);
    for (const it of list) {
      const whole = rows.find((r) => r.document_id === it.document_id && r.heading === it.heading)?.content;
      if (whole && whole.length > (it.content ?? "").length) it.content = whole;
    }
  }));
}

export function capLongItems(items: { content: string }[]): void {
  for (const it of items) {
    if (it.content && it.content.length > MAX_ITEM_CHARS) it.content = it.content.slice(0, MAX_ITEM_CHARS) + " … [text zkrácen]";
  }
}

// --- Citace ---
// Model obcas pise skupinu "[1, 3]" nebo "[W1; W2]". Kontrola platnosti i priznak
// cited ctou jen "[1]", proto skupinu predem rozdelime na "[1][3]". Jen 1-2 cislice,
// aby se nerozdelil a pak neodstranil text jako "[2020, 2021]".
export function splitGroupedCitations(answer: string): string {
  return answer.replace(/\[\s*W?\d{1,2}(?:\s*(?:,|;|\ba\b)\s*W?\d{1,2})+\s*\]/g, (group) =>
    (group.match(/W?\d+/g) ?? []).map((n) => `[${n}]`).join(""));
}
