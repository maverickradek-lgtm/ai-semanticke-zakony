import type { CtxItem, NsMatch } from "./index.ts";

// --- Vyber zneni ucinneho k datu (2026-12-23) ---
// match_chunks hleda jen v zneni oznacenem is_current. V reshardech i starych
// shardech ale zustaly kopie BUDOUCICH zneni s is_current=true a skutecna
// historicka zneni nemaji embedding. Vektorove hledani proto slouzi jen k nalezeni
// predpisu a paragrafu; text se pak vezme ze zneni ucinneho k cilovemu dni
// (as_of_date, jinak dnesek). Nic se nezapisuje.
type LawVersion = {
  shard: string; id: string; base: string; title: string; url: string | null;
  start: string | null; until: string | null; is_current: boolean; has_text: boolean;
};

const VERSION_DATE_RE = /(\d{4}-\d{2}-\d{2})$/;

export function isoOrNull(s: unknown): string | null {
  if (typeof s !== "string") return null;
  const m = s.match(VERSION_DATE_RE);
  return m && m[1] >= "1000-01-01" ? m[1] : null;
}

// Zacatek ucinnosti zneni: valid_from, jinak datum z version_iri, jinak z URL.
export function versionStart(row: { valid_from?: unknown; version_iri?: unknown; url?: unknown }): string | null {
  return isoOrNull(row.valid_from) ?? isoOrNull(row.version_iri) ?? isoOrNull(row.url);
}

export function lawBase(externalId: unknown): string | null {
  return typeof externalId === "string" && externalId ? externalId.split("#")[0] : null;
}

export function pickVersion(versions: LawVersion[], base: string, target: string): LawVersion | null {
  let best: LawVersion | null = null;
  for (const v of versions) {
    if (v.base !== base || !v.start || v.start > target) continue;
    if (v.until && v.until < target) continue;
    if (!best || v.start > best.start! || (v.start === best.start && v.is_current && !best.is_current)) best = v;
  }
  return best;
}

const CZ_MONTHS = ["ledna", "února", "března", "dubna", "května", "června", "července", "srpna", "září", "října", "listopadu", "prosince"];
const EFFECT_CLAUSE_RE =
  /(?:Tento\s+zákon|Tato\s+vyhláška|Toto\s+nařízení)\s+nabývá\s+účinnosti\s+dnem\s+(\d{1,2})\.\s*(\p{L}+)\s+(\d{4})/u;

// Ucinnost celeho predpisu z jeho zaverecneho ustanoveni. Dolozky s vyjimkou
// ("s vyjimkou § ...") zamerne neresime - cast predpisu uz muze byt ucinna.
export function parseEffectClause(content: string): string | null {
  if (/výjimk/i.test(content)) return null;
  const m = content.match(EFFECT_CLAUSE_RE);
  const month = m ? CZ_MONTHS.indexOf(m[2].toLowerCase()) + 1 : 0;
  if (!m || month === 0) return null;
  return `${m[3]}-${String(month).padStart(2, "0")}-${m[1].padStart(2, "0")}`;
}

export type RunSql = (shard: string, run: (sql: any) => Promise<any>) => Promise<any[]>;

// Predpis vydany az po cilovem roce k danemu dni jeste neexistoval, zneni tedy "nechybi".
function issuedAfter(base: string, target: string): boolean {
  const m = base.match(/\/(\d{4})/);
  return !!m && m[1] > target.slice(0, 4);
}

export async function resolveVersions(
  runSql: RunSql,
  shards: string[],
  matches: NsMatch[],
  target: string,
  strict: boolean, // true = dotaz k datu: co nelze dolozit zneni k datu, vyradit
): Promise<{ matches: NsMatch[]; missing: string[] }> {
  const isLaw = (m: NsMatch) => m.doc_type !== "duvodova_zprava" && !!m.law_base;
  // Bez as_of_date se overuji i zneni, ktera NEJSOU budouci (2027-01-01): stovky predpisu
  // maji dve kopie s is_current = true, synchronizace aktualizuje jen jednu z nich
  // a druha zustava ve starem zneni (napr. 235/2004 a 586/1992 v reshardech 01/02 x 05/07).
  const needs = (m: NsMatch) => isLaw(m) && (strict || !!m.effective_from);
  const isFuture = (m: NsMatch) => !!m.effective_from && m.effective_from > target;
  const bases = Array.from(new Set(matches.filter(needs).map((m) => m.law_base!)));
  if (bases.length === 0) return { matches, missing: [] };

  const versions: LawVersion[] = (await Promise.all(shards.map(async (shard) =>
    (await runSql(shard, (sql) => sql`
      select id::text as id, external_id, title, url, version_iri, valid_from::text as valid_from,
             valid_until::text as valid_until, is_current,
             exists (select 1 from chunks c where c.document_id = documents.id) as has_text
      from documents
      where split_part(external_id, '#', 1) = any(${bases}::text[]) and doc_type <> 'duvodova_zprava'
    `)).map((r) => ({
      shard, id: r.id, base: lawBase(r.external_id)!, title: r.title, url: r.url ?? null,
      start: versionStart(r), until: isoOrNull(r.valid_until), is_current: r.is_current === true,
      has_text: r.has_text === true,
    }))
  ))).flat();

  // Zneni bez jedineho useku (nedokonceny import) nesmi vytlacit to, ktere text ma.
  const usable = strict ? versions : versions.filter((v) => v.has_text);
  const chosen = new Map<string, LawVersion | null>(bases.map((b) => [b, pickVersion(usable, b, target)]));

  // Reshard kopie maji STEJNE id jako puvodni dokument ve starem shardu - vzdy porovnavat i shard.
  // Bez as_of_date staci stejne (nebo novejsi ucinne) datum zneni, text se pak znovu necte.
  // Novejsi datum nastane, kdyz seznam zneni z jednoho shardu nedorazil; ukoncene zneni ale neplati.
  const ended = new Set(versions.filter((v) => v.until && v.until < target).map((v) => `${v.shard}|${v.id}`));
  const isSame = (v: LawVersion, m: NsMatch) =>
    (v.id === m.document_id && v.shard === m.shard) ||
    (!strict && !isFuture(m) && m.effective_from! >= v.start! && !ended.has(`${m.shard}|${m.document_id}`));

  const wanted = new Map<string, { ids: Set<string>; headings: Set<string> }>();
  for (const m of matches) {
    const v = needs(m) ? chosen.get(m.law_base!) : null;
    if (!v || isSame(v, m) || !m.heading) continue;
    const w = wanted.get(v.shard) ?? { ids: new Set<string>(), headings: new Set<string>() };
    w.ids.add(v.id);
    w.headings.add(m.heading);
    wanted.set(v.shard, w);
  }
  const texts = new Map<string, string[]>();
  // Dokumenty, jejichz text se opravdu podarilo precist (runSql pri chybe vraci []).
  const loaded = new Set<string>();
  await Promise.all(Array.from(wanted.entries()).map(async ([shard, w]) => {
    const rows = await runSql(shard, (sql) => sql`
      select d.id::text as document_id, c.heading, c.content
      from documents d
      left join chunks c on c.document_id = d.id and c.heading = any(${Array.from(w.headings)}::text[])
      where d.id = any(${Array.from(w.ids)}::uuid[])
      order by d.id, c.chunk_index
    `);
    for (const r of rows) {
      loaded.add(`${shard}|${r.document_id}`);
      if (!r.content) continue;
      const key = `${r.document_id}|${r.heading}`;
      texts.set(key, [...(texts.get(key) ?? []), r.content]);
    }
  }));

  const out: NsMatch[] = [];
  const missing = new Set<string>();
  for (const m of matches) {
    if (!needs(m)) { out.push(m); continue; }
    const v = chosen.get(m.law_base!) ?? null;
    if (v && isSame(v, m)) { out.push(m); continue; }
    const parts = v && m.heading ? texts.get(`${v.id}|${m.heading}`) : undefined;
    // Vic nez 3 useky se stejnym nadpisem (typicky prilohy) nelze jednoznacne sparovat.
    if (v && parts && parts.length <= 3) {
      out.push({ ...m, doc_title: v.title, doc_url: v.url, content: parts.join("\n"), document_id: v.id, shard: v.shard, effective_from: v.start });
    } else if (!strict) {
      // Budouci zneni zustane oznacene svym datem. Stare zneni, ktere v ucinnem nema
      // paragraf se stejnym oznacenim, se oznaci (zruseno, nebo chybi v databazi).
      // Kdyz se text neda jednoznacne sparovat (vic nez 3 useky) nebo se ho nepodarilo
      // precist, oznaci se jen jako starsi.
      if (!v || isFuture(m) || !m.heading) out.push(m);
      else out.push(parts || !loaded.has(`${v.shard}|${v.id}`) ? { ...m, stale_since: v.start! } : {
        // Samotna poznamka nestacila: model zruseny § 77a zakona o DPH dal popisoval jako
        // platny (v61, 2 ze 2). Stary text proto do kontextu nejde, jen informace o zruseni.
        ...m, absent_since: v.start!,
        content: `Ve znění účinném od ${czDate(v.start!)} tento předpis ustanovení ${m.heading} už neobsahuje.`,
      });
    } else if ((!v || !v.has_text) && !m.lexical && !issuedAfter(m.law_base!, target)) {
      missing.add(`${m.doc_title} (${m.law_base})`);
    }
  }
  return { matches: out, missing: Array.from(missing) };
}

// Predpis vyhlaseny, ale jeste neucinny (napr. 231/2025 Sb., ucinny od 2027-01-01),
// ma ve verzi datum vyhlaseni. Skutecnou ucinnost cteme z dolozky "nabyva ucinnosti dnem".
export async function applyEffectClauses(runSql: RunSql, items: CtxItem[]): Promise<void> {
  const byShard = new Map<string, Set<string>>();
  for (const it of items) {
    if (!it.shard || !it.document_id || it.doc_type === "duvodova_zprava") continue;
    byShard.set(it.shard, (byShard.get(it.shard) ?? new Set<string>()).add(it.document_id));
  }
  const dates = new Map<string, string>();
  await Promise.all(Array.from(byShard.entries()).map(async ([shard, ids]) => {
    const rows = await runSql(shard, (sql) => sql`
      select document_id::text as document_id, content from chunks
      where document_id = any(${Array.from(ids)}::uuid[]) and content like '%nabývá účinnosti dnem%' and length(content) < 2000
    `);
    for (const r of rows) {
      const d = parseEffectClause(r.content ?? "");
      if (d && d > (dates.get(r.document_id) ?? "")) dates.set(r.document_id, d);
    }
  }));
  for (const it of items) {
    const d = it.document_id ? dates.get(it.document_id) : undefined;
    if (d && d > (it.effective_from ?? "")) it.effective_from = d;
  }
}

export function dedupeMatches(matches: NsMatch[]): NsMatch[] {
  const byKey = new Map<string, NsMatch>();
  for (const m of matches) {
    const key = `${m.doc_title}|${m.heading}`;
    const prev = byKey.get(key);
    if (!prev || m.similarity > prev.similarity) byKey.set(key, m);
  }
  return Array.from(byKey.values());
}

export function czDate(iso: string): string {
  const [y, m, d] = iso.split("-").map(Number);
  return `${d}. ${m}. ${y}`;
}
// --- konec: vyber zneni ucinneho k datu ---

// --- Datum z textu dotazu ---
const DATE_RE = /(\d{1,2})\.\s*(\d{1,2})\.\s*(\d{4})/;
const YEAR_CONTEXT_RE = /(?:v\s+roce|roku|za\s+rok)\s+(\d{4})/i;

export function extractAsOfDate(text: string, lawCitationMatch: RegExpMatchArray | null): string | null {
  let masked = text;
  if (lawCitationMatch) {
    masked = masked.replace(lawCitationMatch[0], "");
  }
  const dateMatch = masked.match(DATE_RE);
  if (dateMatch) {
    const day = dateMatch[1].padStart(2, "0");
    const month = dateMatch[2].padStart(2, "0");
    const year = dateMatch[3];
    return `${year}-${month}-${day}`;
  }
  const yearMatch = masked.match(YEAR_CONTEXT_RE);
  if (yearMatch) {
    return `${yearMatch[1]}-12-31`;
  }
  return null;
}
