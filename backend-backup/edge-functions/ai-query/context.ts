import type { CtxItem } from "./index.ts";
import { czDate, type RunSql } from "./versions.ts";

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
// always = platne i pro paragraf nalezeny jen podle slov nebo az na dalsim miste.
const DEFINITIONS: { law: string; used: RegExp; heading: string; always?: boolean; note?: string }[] = [{
  law: "563/1991 Sb.",
  used: /(?:mikro|mal\p{L}{1,3}|středn\p{L}{1,3}|velk\p{L}{1,3})\s+účetní(?:ch|mi?)?\s+jednot/iu,
  heading: "§ 1b",
}, {
  // § 246 mluvi o "lhute pro podani namitek", jeji delka (15 dnu) je v § 242.
  law: "134/2016 Sb.",
  used: /lhůt\p{L}* pro podání námitek/iu,
  heading: "§ 242",
  always: true,
  note: "stanoví délku lhůty pro podání námitek, na kterou odkazuje § 246",
}, {
  // Rozklad: podle § 152 se pouziji ustanoveni o odvolani, lhuta je v § 83.
  law: "500/2004 Sb.",
  used: /rozklad\p{L}*[\s\S]*ustanovení o odvolání/iu,
  heading: "§ 83",
  always: true,
  note: "odvolací lhůta, podle § 152 odst. 5 platí i pro rozklad",
}, {
  // § 196 rozlisuje lhutu podle "jednoduche stavby", jejich vycet je jen v priloze.
  law: "283/2021 Sb.",
  used: /v případě jednoduché stavby/iu,
  heading: "Příloha č. 2",
  always: true,
  note: "výčet jednoduchých staveb pro lhůtu v § 196; uveď podmínky, za kterých stavba jednoduchá je, i lhůtu pro ostatní stavby",
}, {
  // Kratsi doba u pouzite veci je v samostatnem paragrafu, § 2165 na nej neodkazuje.
  law: "89/2012 Sb.",
  used: /vadu, která se na věci projeví v době dvou let od převzetí/iu,
  heading: "§ 2168",
  always: true,
  note: "výjimka z § 2165 pro použité (ojeté) věci: základní doba je dva roky, kratší platí jen po dohodě stran",
}, {
  // Prilohy s vyctem sluzeb a zbozi rikaji jen "snizena sazba", procenta jsou v § 47.
  law: "235/2004 Sb.",
  used: /Seznam (?:služeb|zboží) podléhající\p{L}*[^.]{0,40}snížené sazbě daně|snížené sazbě daně podléh/iu,
  heading: "§ 47",
  always: true,
  note: "stanoví výši sazeb daně pro služby a zboží z příloh",
}];

const REF_RE = /§\s*(\d+[a-z]*)(?![\p{L}\d])/gu;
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
  const eligible = items.filter((it) => it.shard && it.document_id && it.content && !isExplanatory(it));
  const top = new Set(eligible.filter((it) => !it.lexical).slice(0, MAX_LINK_SOURCES));
  const present = new Set(items.map((it) => `${it.document_id}|${it.heading}`));
  const byShard = new Map<string, Map<string, { item: CtxItem; headings: Set<string>; defs: Set<string> }>>();
  for (const it of eligible) {
    const defs = DEFINITIONS
      .filter((d) => d.law === it.law_base && (d.always || top.has(it)) && d.used.test(it.content))
      .map((d) => d.heading);
    const headings = [...(top.has(it) ? referencedHeadings(it.content) : []), ...defs].filter((h) => !present.has(`${it.document_id}|${h}`));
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
    const defHeadings = Array.from(new Set(Array.from(docs.values()).flatMap((d) => Array.from(d.defs))));
    // Pevne vazby se ctou zvlast bez razeni: stare shardy nemaji funkci cz_search_text
    // a dotaz nize v nich proto skonci chybou.
    const defsFound = defHeadings.length === 0 ? [] : await runSql(shard, (sql) => sql`
      select c.document_id::text as document_id, c.heading,
             string_agg(c.content, ' ' order by c.chunk_index) as content, 0 as hits, 0::float as rank
      from chunks c
      where c.document_id = any(${Array.from(docs.keys())}::uuid[]) and c.heading = any(${defHeadings}::text[])
      group by c.document_id, c.heading
    `);
    // Poradi: kolik ruznych slov dotazu ustanoveni obsahuje, pak ts_rank.
    const ranked = await runSql(shard, (sql) => sql`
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
    const isDefRow = (r: any) => !!docs.get(r.document_id)?.defs.has(r.heading);
    return [...defsFound.filter(isDefRow), ...ranked.filter((r) => !isDefRow(r))]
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

// --- Prekonany text (2026-12-31) ---
// Duvodove zpravy popisuji i upravu, kterou zakon teprve menil, a clanky novel
// obsahuji zneni platne jen do dalsi novely. Model z nich bral sazby a lhuty, i kdyz
// platny paragraf v kontextu byl (urok z prodleni, zprava o financnich kontrolach).
const isAmending = (it: CtxItem) =>
  !it.doc_type.startsWith("predpis_eu") && /^čl\./i.test(it.heading ?? "") &&
  (/kter(?:ým|ou)\s+se\s+mění/i.test(it.doc_title) || /se\s+mění\s+takto/i.test(it.content.slice(0, 5000)));
// Cast textu v databazi ma stale HTML znacky ("<var>Čl. II</var> Přechodné ustanovení").
const isTransitional = (it: CtxItem) =>
  /^\s*Čl\.\s*\S+\s+Přechodn/i.test(it.content.slice(0, 500).replace(/<[^>]*>/g, " "));

// Predpis, ktery clanek novely meni: prvni "č. N/RRRR Sb." v textu.
export function amendedLaw(content: string): string | null {
  const m = content.match(/č\.\s*(\d+)\/(\d{4})\s*Sb/);
  return m ? `${m[1]}/${m[2]} Sb.` : null;
}

const fixedLink = (it: CtxItem) => DEFINITIONS.find((d) => d.note && d.law === it.law_base && d.heading === it.heading);

// Ustanoveni, ktera model opakovane cte spatne, i kdyz je ma v kontextu. "Zalohy ve
// vysi 40 %" v § 38a vykladal jako uhrn a delil je dvema (2 x 20 000 misto 2 x 40 000 Kc).
// Poznamka primo u paragrafu nestacila (v60: chybne 3 ze 4), proto je az tesne pred dotazem.
const CLARIFICATIONS: { law: string; heading: string; query: RegExp; note: string }[] = [{
  law: "586/1992 Sb.",
  heading: "§ 38a",
  query: /z[aá]loh/iu,
  note: "Výklad k § 38a zákona o daních z příjmů: 40 % podle odst. 3 a 1/4 podle odst. 4 je výše KAŽDÉ jednotlivé zálohy, ne jejich součet. Při dani 30 001 až 150 000 Kč se platí dvě zálohy, každá 40 % (dohromady 80 %). Nepiš, že 40 % je celkem za rok, a neděl je počtem záloh.",
}];

export function clarificationNotes(items: CtxItem[], query: string): string {
  return CLARIFICATIONS
    .filter((c) => c.query.test(query) && items.some((it) => !isExplanatory(it) && it.law_base === c.law && it.heading === c.heading))
    .map((c) => c.note)
    .join("\n");
}

export function sourceNote(it: CtxItem): string {
  if (it.absent_since) {
    return ` [STARŠÍ ZNĚNÍ – ve znění účinném od ${czDate(it.absent_since)} toto ustanovení není; jeho dřívější obsah neuváděj]`;
  }
  if (it.stale_since) {
    return ` [STARŠÍ ZNĚNÍ – od ${czDate(it.stale_since)} platí novější znění, text se mohl změnit; v odpovědi na to upozorni]`;
  }
  const link = fixedLink(it);
  if (link) return ` [${link.note}]`;
  if (isExplanatory(it)) return " [DŮVODOVÁ ZPRÁVA – není to platný předpis, může popisovat dřívější úpravu]";
  if (isAmending(it) && !isTransitional(it)) return " [TEXT NOVELY – může být překonaný pozdější změnou]";
  return "";
}

// Poradi v kontextu: predpisy a judikatura, pak novely, nakonec duvodove zpravy.
// Clanek novely se vynecha, kdyz je v kontextu primo zneni predpisu, ktery meni.
// Zustane, kdyz jeste neni ucinny, jde o prechodna ustanoveni, nebo se na novely
// uzivatel pta.
export function arrangeContext(items: CtxItem[], directCount: number, query: string, targetDate: string): CtxItem[] {
  const direct = items.slice(0, directCount);
  const rest = items.slice(directCount);
  const inForce = new Set(items.filter((it) => !isExplanatory(it) && !isAmending(it) && it.law_base).map((it) => it.law_base!));
  const wantsAmendments = /novel|přechodn|(?<!\p{L})čl\./iu.test(query);
  const superseded = (it: CtxItem) => {
    if (wantsAmendments || !isAmending(it) || isTransitional(it)) return false;
    if ((it.effective_from ?? "") > targetDate) return false;
    if (it.law_base && query.replace(/\s/g, "").includes(it.law_base.replace(/\s*Sb\.$/, ""))) return false;
    const law = amendedLaw(it.content);
    return !!law && inForce.has(law);
  };
  const rank = (it: CtxItem) => isExplanatory(it) ? 2 : isAmending(it) ? 1 : 0;
  const out = [...direct, ...rest.filter((it) => !superseded(it)).sort((a, b) => rank(a) - rank(b))];
  // Doplneny paragraf patri hned za ten, ktery na nej odkazuje; na konci ho model prehlizel.
  for (const it of rest) {
    const link = fixedLink(it);
    const from = out.indexOf(it);
    const source = link ? out.findIndex((s) => s.law_base === link.law && s !== it && link.used.test(s.content)) : -1;
    if (source < directCount || source > from) continue;
    out.splice(from, 1);
    out.splice(source + 1, 0, it);
  }
  return out;
}

export const SUPERSEDED_NOTE =
  "Platné znění předpisu má vždy přednost. Položky označené [DŮVODOVÁ ZPRÁVA …] a [TEXT NOVELY …] mohou popisovat zrušenou úpravu: sazby, částky, lhůty a podmínky z nich neuváděj jako platné, pokud je nepotvrzuje jiná položka se zněním předpisu. Když se liší, řiď se zněním předpisu. Když platný předpis číslo sám neuvádí a jen odkazuje jinam, napiš, kam odkazuje, a číslo z důvodové zprávy nedoplňuj.";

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
