// Prevod oficialnich zdroju na useky pro databazi. Ciste funkce bez zavislosti,
// stejny kod jde spustit v prohlizeci nad stazenym zdrojem.
export type Chunk = { heading: string; content: string };
type Section = { heading: string; lines: string[] };

const MAX_CHARS = 3000;
const ENTITIES: Record<string, string> = { nbsp: " ", amp: "&", lt: "<", gt: ">", quot: '"', apos: "'" };

export function decode(t: string): string {
  return t.replace(/&(?:#x([0-9a-f]+)|#(\d+)|(\w+));/gi, (all, hex, dec, name) =>
    hex ? String.fromCodePoint(parseInt(hex, 16)) : dec ? String.fromCodePoint(+dec) : ENTITIES[name] ?? all);
}

const squeeze = (t: string) => t.replace(/[\s\u00a0]+/g, " ").trim();

// EUR-Lex: jeden blok = jeden radek, cislo odstavce ci pismeno se spoji s textem.
export function htmlLines(html: string): string[] {
  const text = html
    .replace(/<(script|style)\b[\s\S]*?<\/\1>|<!--[\s\S]*?-->/gi, " ")
    .replace(/\(\s*<a\b[^>]*>\s*<span class="superscript">[\s\S]*?<\/a>\s*\)/gi, " ") // odkaz na poznamku pod carou
    .replace(/\s*\n\s*/g, " ")
    .replace(/<(?:br|\/p|\/div|\/li|\/tr|\/td)\b[^>]*>/gi, "\n")
    .replace(/<[^>]+>/g, " ");
  const out: string[] = [];
  let label = "";
  for (const raw of decode(text).split("\n")) {
    const line = squeeze(raw.replace(/[►▼◄](?:[A-Z]\d*)?/g, " ")); // znacky zmen v konsolidovanem zneni
    if (!line) continue;
    if (/^(?:\d{1,3}[A-Z]?\.?|[a-zá-ž]{1,2}\)|[ivx]+\)|—|–|•)$/.test(line)) { label = label ? `${label} ${line}` : line; continue; }
    out.push(label ? `${label} ${line}` : line);
    label = "";
  }
  return out;
}

// Rozdeli oddil na useky do MAX_CHARS po celych radcich; opakovany nadpis dostane poradi,
// protoze ai-query stejny nadpis u tehoz dokumentu povazuje za duplicitu.
export function toChunks(sections: Section[], context: (s: Section) => string): Chunk[] {
  const used = new Map<string, number>();
  const out: Chunk[] = [];
  for (const s of sections) {
    const parts: string[] = [];
    let cur = "";
    for (const line of s.lines.flatMap((l) => splitLong(l))) {
      if (cur && cur.length + line.length + 1 > MAX_CHARS) { parts.push(cur); cur = ""; }
      cur += (cur ? "\n" : "") + line;
    }
    if (cur) parts.push(cur);
    for (const p of parts) {
      const n = (used.get(s.heading) ?? 0) + 1;
      used.set(s.heading, n);
      out.push({ heading: n > 1 ? `${s.heading} (pokračování ${n})` : s.heading, content: `${context(s)}\n${p}` });
    }
  }
  return out;
}

function splitLong(line: string): string[] {
  const out: string[] = [];
  while (line.length > MAX_CHARS) {
    const dot = line.lastIndexOf(". ", MAX_CHARS);
    const at = dot > MAX_CHARS / 2 ? dot + 1 : line.lastIndexOf(" ", MAX_CHARS);
    out.push(line.slice(0, at).trim());
    line = line.slice(at).trim();
  }
  return [...out, line];
}

// --- GDPR (konsolidovane zneni) ---
export function parseGdpr(html: string): Chunk[] {
  const marks = Array.from(html.matchAll(/<div\b[^>]*\bid="(cpt_[IVX]+(?:\.sct_\d+)?|art_\d+|fnp_\d+)"/g));
  let chapter = "", part = "";
  const sections: (Section & { where: string })[] = [];
  marks.forEach((m, i) => {
    const lines = htmlLines(html.slice(m.index!, marks[i + 1]?.index ?? html.length));
    const id = m[1];
    if (id.startsWith("fnp_")) return;
    if (id.startsWith("cpt_")) {
      const name = `${lines[0]} – ${lines[1] ?? ""}`;
      if (id.includes(".sct_")) part = name; else { chapter = name; part = ""; }
      return;
    }
    const n = id.slice(4);
    const title = lines[1] ?? "";
    sections.push({ heading: `Článek ${n} – ${title}`, lines: lines.slice(2), where: [chapter, part].filter(Boolean).join(", ") });
  });
  return toChunks(sections, (s) => `GDPR, ${(s as Section & { where: string }).where}\n${s.heading}`);
}

// --- IAS 7 z konsolidovaneho narizeni 2023/1803 ---
export function parseIas(html: string, number: number, label: string): Chunk[] {
  const titles = Array.from(html.matchAll(/<p class="title-gr-seq-level-1"[^>]*>([\s\S]*?)<\/p>/g))
    .map((m) => ({ at: m.index!, text: htmlLines(m[1]).join(" ") }));
  const from = titles.findIndex((t) => t.text === `MEZINÁRODNÍ ÚČETNÍ STANDARD ${number}`);
  if (from < 0) return [];
  const to = titles.slice(from + 1).find((t) => /^(MEZINÁRODNÍ|IFRIC|INTERPRETACE|SIC)/.test(t.text));
  const body = html.slice(titles[from].at, to?.at ?? html.length);
  const heads = Array.from(body.matchAll(/<p class="title-gr-seq-level-(\d)"[^>]*>([\s\S]*?)<\/p>/g));
  const sections: Section[] = [];
  let main = "";
  heads.forEach((h, i) => {
    const text = htmlLines(h[2]).join(" ");
    if (h[1] === "1" || !text) return;
    if (h[1] === "2") main = text;
    const lines = htmlLines(body.slice(h.index! + h[0].length, heads[i + 1]?.index ?? body.length));
    if (lines.length > 0) sections.push({ heading: h[1] === "2" || !main ? text : `${main} – ${text}`, lines });
  });
  return toChunks(sections, (s) => `${label}, ${s.heading}`);
}

// --- Ceske ucetni standardy 701-710 (docx Ministerstva financi) ---
export async function unzip(buf: Uint8Array): Promise<Map<string, Uint8Array>> {
  const v = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  let e = buf.length - 22;
  while (e >= 0 && v.getUint32(e, true) !== 0x06054b50) e--;
  if (e < 0) throw new Error("neplatny ZIP");
  const out = new Map<string, Uint8Array>();
  let p = v.getUint32(e + 16, true);
  for (let i = v.getUint16(e + 10, true); i > 0; i--) {
    const [method, size, nameLen] = [v.getUint16(p + 10, true), v.getUint32(p + 20, true), v.getUint16(p + 28, true)];
    const at = v.getUint32(p + 42, true);
    const name = new TextDecoder().decode(buf.subarray(p + 46, p + 46 + nameLen));
    const start = at + 30 + v.getUint16(at + 26, true) + v.getUint16(at + 28, true);
    const raw = buf.slice(start, start + size);
    out.set(name, method === 0 ? raw : new Uint8Array(
      await new Response(new Blob([raw]).stream().pipeThrough(new DecompressionStream("deflate-raw"))).arrayBuffer()));
    p += 46 + nameLen + v.getUint16(p + 30, true) + v.getUint16(p + 32, true);
  }
  return out;
}

type Level = { start: number; fmt: string; text: string };
const val = (xml: string, tag: string) => xml.match(new RegExp(`<w:${tag} w:val="([^"]*)"`))?.[1];

// Cislovani odstavcu ("5.1.", "a)") Word do textu neuklada, je potreba ho dopocitat.
function numbering(xml: string, stylesXml: string) {
  const abstracts = new Map<string, Level[]>();
  for (const a of xml.matchAll(/<w:abstractNum\b[^>]*w:abstractNumId="(\d+)"[\s\S]*?<\/w:abstractNum>/g)) {
    const levels: Level[] = [];
    for (const l of a[0].matchAll(/<w:lvl\b[^>]*w:ilvl="(\d)"[\s\S]*?<\/w:lvl>/g)) {
      levels[+l[1]] = { start: +(val(l[0], "start") ?? 1), fmt: val(l[0], "numFmt") ?? "decimal", text: decode(val(l[0], "lvlText") ?? "") };
    }
    abstracts.set(a[1], levels);
  }
  const nums = new Map<string, { abs: string; restart: Map<number, number> }>();
  for (const n of xml.matchAll(/<w:num\b[^>]*w:numId="(\d+)"[\s\S]*?<\/w:num>/g)) {
    const restart = new Map<number, number>();
    for (const o of n[0].matchAll(/<w:lvlOverride w:ilvl="(\d)"[\s\S]*?<\/w:lvlOverride>/g)) {
      const s = val(o[0], "startOverride");
      if (s) restart.set(+o[1], +s);
    }
    nums.set(n[1], { abs: val(n[0], "abstractNumId") ?? "", restart });
  }
  const styles = new Map<string, string>();
  for (const s of stylesXml.matchAll(/<w:style\b[^>]*w:styleId="([^"]+)"[\s\S]*?<\/w:style>/g)) {
    const np = s[0].match(/<w:numPr>[\s\S]*?<\/w:numPr>/)?.[0];
    if (np) styles.set(s[1], np);
  }
  const counters = new Map<string, number[]>();
  const seen = new Set<string>();
  const roman = (n: number) => ["", "i", "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x", "xi", "xii"][n] ?? String(n);
  return (pXml: string): string => {
    const np = pXml.match(/<w:numPr>[\s\S]*?<\/w:numPr>/)?.[0] ?? styles.get(val(pXml, "pStyle") ?? "");
    const id = np ? val(np, "numId") : undefined;
    const num = id && id !== "0" ? nums.get(id) : undefined;
    const levels = num ? abstracts.get(num.abs) : undefined;
    const lvl = +(np ? val(np, "ilvl") ?? 0 : 0);
    if (!num || !levels?.[lvl]) return "";
    const c = counters.get(num.abs) ?? [];
    counters.set(num.abs, c);
    if (!seen.has(id!)) {
      seen.add(id!);
      for (const [l, s] of num.restart) { c.length = Math.min(c.length, l); c[l] = s - 1; }
    }
    c.length = Math.min(c.length, lvl + 1);
    for (let i = 0; i <= lvl; i++) if (c[i] === undefined) c[i] = (levels[i]?.start ?? 1) - (i === lvl ? 1 : 0);
    c[lvl]++;
    if (levels[lvl].fmt === "bullet") return "–";
    return levels[lvl].text.replace(/%(\d)/g, (_, d) => {
      const n = c[+d - 1] ?? 1, f = levels[+d - 1]?.fmt;
      return f === "lowerLetter" ? String.fromCharCode(96 + n) : f === "upperLetter" ? String.fromCharCode(64 + n) : f === "lowerRoman" ? roman(n) : String(n);
    });
  };
}

export async function docxLines(file: Uint8Array): Promise<string[]> {
  const zip = await unzip(file);
  const read = (n: string) => new TextDecoder().decode(zip.get(n) ?? new Uint8Array());
  const label = numbering(read("word/numbering.xml"), read("word/styles.xml"));
  const para = (xml: string) => {
    const text = squeeze(decode(Array.from(xml.matchAll(/<w:t(?: [^>]*)?>([^<]*)<\/w:t>|<w:(tab|br|cr)\b[^>]*\/>|<w:noBreakHyphen\/>/g))
      .map((m) => m[1] ?? (m[2] ? " " : "-")).join("")));
    return text ? squeeze(`${label(xml)} ${text}`) : "";
  };
  const paras = (xml: string) => Array.from(xml.matchAll(/<w:p(?: [^>]*)?>[\s\S]*?<\/w:p>/g)).map((m) => para(m[0])).filter(Boolean);
  const body = read("word/document.xml").replace(/^[\s\S]*?<w:body>/, "");
  const out: string[] = [];
  // Radek tabulky = jeden radek textu "a | b | c".
  for (const block of body.split(/(<w:tbl>[\s\S]*?<\/w:tbl>)/)) {
    if (!block.startsWith("<w:tbl>")) { out.push(...paras(block)); continue; }
    for (const row of block.matchAll(/<w:tr(?: [^>]*)?>[\s\S]*?<\/w:tr>/g)) {
      const cells = Array.from(row[0].matchAll(/<w:tc(?: [^>]*)?>[\s\S]*?<\/w:tc>/g)).map((c) => paras(c[0]).join(" "));
      if (cells.some(Boolean)) out.push(cells.join(" | "));
    }
  }
  return out;
}

// Vyhlaska 410/2009 a standardy mluvi jen o "nekterych vybranych ucetnich jednotkach"; bez
// vyctu by dotaz na obec nebo prispevkovou organizaci nesel spojit se spravnym textem.
const CUS_SCOPE = "platí pro obce, kraje, příspěvkové organizace, organizační složky státu a státní fondy";

export function parseCus(lines: string[], number: number, title: string): Chunk[] {
  const sections: Section[] = [];
  let expected = 1, chapter = "";
  for (const line of lines) {
    const m = line.match(/^(\d{1,2})\.\s+(\p{Lu}[^|]{2,110})$/u);
    // Podkapitola ("5.5. Uctovani ... – prijemce"); bezny odstavec nema tvar nazvu.
    const sub = line.match(/^(\d{1,2})\.\d{1,2}\.\s+(?!Účetní jednotka|Příspěvková|Pro účely|Postupem|Nestanoví|Úbytek|Zásoby se|Při )\p{Lu}[^|]{2,140}$/u);
    const annex = /^Příloha(?: č\. ?\d+)?\b[^|]{0,120}$/u.test(line);
    if (m && +m[1] === expected && !/[.;:]$/.test(line)) {
      chapter = `${m[1]}. ${m[2]}`;
      sections.push({ heading: chapter, lines: [] });
      expected++;
    } else if (sub && +sub[1] === expected - 1 && !/[.;:,]$/.test(line)) {
      sections.push({ heading: line, lines: [`(${chapter})`] });
    } else if (annex) {
      sections.push({ heading: line, lines: [] });
    } else if (sections.length > 0) {
      sections[sections.length - 1].lines.push(line);
    }
  }
  // Oddil "Cil" je jen vycet rozvahovych polozek a uctu bez pravidel. Ve vyhledavani prebijel
  // skutecna pravidla (u dotazu na opravne polozky obce pak model prehledl § 65 vyhlasky).
  return toChunks(sections.filter((s) => !/^1\. Cíl/.test(s.heading) && s.lines.some((l) => !l.startsWith("("))),
    (s) => `Český účetní standard č. ${number} – ${title} (${CUS_SCOPE})\n${s.heading}`);
}
