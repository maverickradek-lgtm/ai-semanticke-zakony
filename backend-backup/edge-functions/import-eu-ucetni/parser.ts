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

// --- Standardy IAS a IFRS z konsolidovaneho narizeni 2023/1803 ---
export function parseIas(html: string, id: string, label: string): Chunk[] {
  const titles = Array.from(html.matchAll(/<p class="title-gr-seq-level-1"[^>]*>([\s\S]*?)<\/p>/g))
    .map((m) => ({ at: m.index!, text: htmlLines(m[1]).join(" ") }));
  const [kind, number] = id.split(" ");
  const name = `${kind === "IAS" ? "MEZINÁRODNÍ ÚČETNÍ STANDARD" : "MEZINÁRODNÍ STANDARD ÚČETNÍHO VÝKAZNICTVÍ"} ${number}`;
  const from = titles.findIndex((t) => t.text === name);
  if (from < 0) return [];
  const to = titles.slice(from + 1).find((t) => /^(MEZINÁRODNÍ|IFRIC|INTERPRETACE|SIC)/.test(t.text));
  const body = html.slice(titles[from].at, to?.at ?? html.length);
  const heads = Array.from(body.matchAll(/<p class="title-gr-seq-level-(\d)"[^>]*>([\s\S]*?)<\/p>/g));
  const sections: Section[] = [];
  let main = "";
  heads.forEach((h, i) => {
    const text = htmlLines(h[2]).join(" ");
    if (h[1] === "1" || !text) return;
    // IFRS 18 ma nadpisy dodatku o uroven niz nez ostatni standardy.
    const top = h[1] === "2" || /^Dodatek [A-Z]$/.test(text);
    if (top) main = text;
    const lines = htmlLines(body.slice(h.index! + h[0].length, heads[i + 1]?.index ?? body.length));
    if (lines.length > 0) sections.push({ heading: top || !main ? text : `${main} – ${text}`, lines });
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

// --- Ceske ucetni standardy pro podnikatele 001-023 (PDF Ministerstva financi) ---
// Uplne zneni vydalo MF naposledy k 1. 1. 2018; zmeny od 1. 1. 2024 jsou jen ve Financnim
// zpravodaji 17/2023. Kazda nahrada musi najit prave jedno misto, jinak import skonci chybou.
export const FZ_2023: { std: number; point: string; from: string | null; to: string }[] = [
  { std: 1, point: "2.2.1.", from: "českou", to: "měnu účetnictví" },
  { std: 2, point: "2.1.4.", from: null, to: "Po otevření účetních knih se podle § 4 odst. 15 a § 7 odst. 4 zákona a § 15a vyhlášky zaúčtují případné rozdíly jako účetní případ prvního měsíce nového účetního období souvztažným zápisem na příslušném účtu účtové skupiny 42 - Fondy ze zisku na převedené výsledky hospodaření vykazovaném v položce „A.IV.2. Jiný výsledek hospodaření minulých let (+/-)“. Při změně měny účetnictví po otevření účetních knih se podle § 61e odst. 5 vyhlášky zaúčtují kurzové rozdíly zaúčtované podle § 60 odst. 3 věty druhé vyhlášky souvztažným zápisem pro příslušné účty cenných papírů nebo podílů." },
  { std: 6, point: "2.1.", from: "§ 24 odst. 6 až 9", to: "§ 24a až § 24d" },
  { std: 6, point: "2.3.", from: "zahraničních", to: "cizích" },
  { std: 6, point: "2.3.", from: "Kč", to: "měnu účetnictví" },
  { std: 13, point: "4.2.", from: "koruny", to: "jednotky měny účetnictví" },
  { std: 16, point: "3.1.", from: "českých korunách", to: "měně účetnictví" },
  { std: 23, point: "2.2.", from: null, to: "Volba metody, koncepce a modelu přehledu o peněžních tocích, obsahová náplň peněžních prostředků a peněžních ekvivalentů a dalších ukazatelů je při respektování ustanovení § 40, 41, 42, 43 a 61e vyhlášky v pravomoci účetní jednotky." },
];
const CUS500_SCOPE = "pro podnikatele účtující podle vyhlášky č. 500/2002 Sb., znění pro účetní období začínající od 1. 1. 2024";
const POINT = /^(\d{1,2}(?:\.\s?\d{1,2})*\.?) ?(?=\S)/;
const START = /^(?:\d{1,2}\.(?:\s?\d{1,2}\.?)*(?= ?[\p{L}„]|$)|[a-z]{1,2}\)|[ivx]+\.|[–\-*\uf0a7])/u;

// Radky PDF spoji do odstavcu; radek zacinajici cislem, pismenem ci odrazkou je novy odstavec.
export function pdfParagraphs(lines: string[]): string[] {
  const out: string[] = [];
  let prev = "";
  for (let i = 0; i < lines.length; i++) {
    const line = squeeze(lines[i].replace(/\uf0a7/g, "–"));
    if (!line || lines[i].startsWith("\f") || (/^\d{1,3}$/.test(line) && (i === 0 || lines[i - 1].startsWith("\f") || !lines[i - 1].trim()))) continue;
    const fresh = (START.test(line) && !/ (?:bod[uě]|bodech|bodů)$/.test(prev)) || (prev.length < 70 && /^\p{Lu}/u.test(line));
    if (fresh || out.length === 0) out.push(line); else out[out.length - 1] += ` ${line}`;
    prev = line;
  }
  return out;
}

const key = (label: string) => label.split(".").map((x) => x.trim()).filter(Boolean).join(".");
export type Standard = { number: number; title: string; paragraphs: string[]; chunks: Chunk[] };
export function parseCusPodnikatele(lines: string[]): Standard[] {
  const at = lines.flatMap((l, i) => /^\s*Český účetní standard pro podnikatele č\. ?0\d\d\s*$/.test(l) ? [i] : []);
  const done = new Set<number>();
  const out: Standard[] = [];
  at.forEach((from, k) => {
    const number = Number(lines[from].match(/0(\d\d)/)![1]);
    const block = lines.slice(from + 1, at[k + 1] ?? lines.length);
    const goal = block.findIndex((l) => /^\s*1\. Cíl/.test(l));
    if (goal < 0) return; // zruseny standard
    const title = squeeze(block.slice(0, goal).filter((l) => !/^\f|^\s*\d+\s*$/.test(l)).join(" "));
    const all = pdfParagraphs(block.slice(goal));
    // Oddil "Cil" je jen vycet polozek; opakuje se v nem i cislovani 2., 3., proto zacatek podle nazvu.
    const start = all.findIndex((p) => /^2\. (?:Obsahové vymezení|Postup|Vymezení pojmů|Vyrovnání)/.test(p));
    if (start < 0) throw new Error(`CUS ${number}: nenalezen oddil 2`);
    const paragraphs = all.slice(start);

    FZ_2023.forEach((c, i) => {
      if (c.std !== number) return;
      const first = paragraphs.findIndex((p) => p.replace(/^(\d+\.) (?=\d)/, "$1").startsWith(`${c.point} `));
      if (first < 0) throw new Error(`CUS ${number}: nenalezen bod ${c.point}`);
      let last = first + 1;
      while (last < paragraphs.length && !/^\d+\.\s?\d/.test(paragraphs[last]) && !/^\d+\. \p{Lu}/u.test(paragraphs[last])) last++;
      if (c.from === null) paragraphs.splice(first, last - first, `${c.point} ${c.to}`);
      else {
        const hits = paragraphs.slice(first, last).flatMap((p, j) => p.split(c.from!).length === 2 ? [first + j] : p.includes(c.from!) ? [-1, -1] : []);
        if (hits.length !== 1) throw new Error(`CUS ${number} bod ${c.point}: zmena nalezena ${hits.length}x`);
        paragraphs[hits[0]] = paragraphs[hits[0]].replace(c.from, c.to);
      }
      done.add(i);
    });

    const sections: (Section & { path: string[] })[] = [];
    let path: { depth: number; text: string }[] = [];
    let expected = 2;
    for (const p of paragraphs) {
      if (/^[\d.\s]+zrušen$/.test(p)) { if (/^\d+\. /.test(p)) expected++; continue; }
      const label = p.match(POINT)?.[1];
      const depth = label ? label.split(".").filter(Boolean).length : 0;
      const chapter = depth === 1 && parseInt(label!) === expected;
      const name = /^[\d.\s]+\p{Lu}[^|]{2,150}$/u.test(p) && !/[.;:,]$/.test(p) &&
        !/ (?:se|je|jsou|lze|zejména|při|za|účtuje|zaúčtují|rozumí|musí|obsahují|sledují|například i?|bylo|které|vykazovaném)(?:[ ,]|$)/.test(p.replace(/ při | za /g, (m, o) => o + m.length >= p.length ? m : " _ "));
      if (depth > 0 && name && (depth > 1 ? parseInt(label!) === expected - 1 : chapter)) {
        if (chapter) expected++;
        path = [...path.filter((x) => x.depth < depth), { depth, text: p }];
        sections.push({ heading: p, lines: [], path: path.slice(0, -1).map((x) => x.text) });
        continue;
      }
      // Bod mimo aktualni podkapitolu (za "3.1.4. Likvidace" nasleduje "3.2. ...") patri k nadrazenemu nadpisu.
      if (depth > 1) {
        const inside = path.filter((x) => `${key(label!)}.`.startsWith(`${key(x.text.match(POINT)![1])}.`));
        if (inside.length > 0 && inside.length < path.length) {
          path = inside;
          sections.push({ heading: path[path.length - 1].text, lines: [], path: path.slice(0, -1).map((x) => x.text) });
        }
      }
      if (sections.length === 0) throw new Error(`CUS ${number}: text pred prvnim oddilem`);
      sections[sections.length - 1].lines.push(p);
    }
    out.push({ number, title, paragraphs, chunks: toChunks(sections.filter((s) => s.lines.length > 0), (s) =>
      [`Český účetní standard pro podnikatele č. ${String(number).padStart(3, "0")} – ${title} (${CUS500_SCOPE})`, ...(s as Section & { path: string[] }).path, s.heading].join("\n")) });
  });
  if (done.size !== FZ_2023.length) throw new Error(`Financni zpravodaj 17/2023: pouzito ${done.size} z ${FZ_2023.length} zmen`);
  return out;
}
