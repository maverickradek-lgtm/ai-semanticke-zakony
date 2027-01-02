import { createClient } from "jsr:@supabase/supabase-js@2";
import postgresLib from "npm:postgres";
import { getDocumentProxy } from "npm:unpdf@0.11.0";
import { type Chunk, docxLines, parseCus, parseCusPodnikatele, parseGdpr, parseIas, unzip } from "./parser.ts";

// Import GDPR, standardu IAS/IFRS a ceskych ucetnich standardu (001-023 a 701-710) z oficialnich zdroju.
// Jen pro spravce. { what } = nanecisto, { what, write: true } = zapis textu,
// { what, embed: true } = doplneni chybejicich embeddingu (po davkach).
// { what, id, replace: true } = vymena jednoho dokumentu bez vypadku: embeddingy se spocitaji
// predem v pameti a stary text se nahradi az hotovym novym v jedne transakci.
// Dlouhy dokument (IFRS 9) se do casoveho limitu funkce nevejde: { what, id, range: [od, do] }
// vrati embeddingy casti useku a { what, id, replace: true, vectors } je pak zapise najednou.
// Opakovane spusteni je bezpecne: beze zmeny zdroje se nic neprepise.
const EUR_LEX = "https://eur-lex.europa.eu/legal-content/CS/TXT";
// Web EUR-Lex automaticke stahovani odmita; Cellar je oficialni rozhrani Uradu pro publikace EU pro stroje.
const CELLAR = "https://publications.europa.eu/resource/celex";
const MF_PAGE = "https://mf.gov.cz/cs/dane-a-ucetnictvi/ucetnictvi/ucetni-reforma-verejnych-financi-ucetnic/pravni-predpisy/ceske-ucetni-standardy-pro-ucetnictvi-st/2016/ceske-ucetni-standardy-c-701-az-c-710-pr-23618";
const MF_ZIP = "https://mf.gov.cz/assets/attachments/Ucetnictvi_Prehled_2016-01-07_UZ-CUS-c-701-az-c-710-bez-vyznaceni-zmen-pro-rok-2016.zip";
const CUS_TITLES: Record<number, string> = {
  701: "Účty a zásady účtování na účtech",
  702: "Otevírání a uzavírání účetních knih",
  703: "Transfery",
  704: "Fondy účetní jednotky",
  705: "Rezervy",
  706: "Opravné položky a vyřazení pohledávek",
  707: "Zásoby",
  708: "Odpisování dlouhodobého majetku",
  709: "Vlastní zdroje",
  710: "Dlouhodobý nehmotný majetek a dlouhodobý hmotný majetek",
};
const CUS500_PDF = "https://mf.gov.cz/assets/attachments/Ucetnictvi_2018_Ceske-ucetni-standardy-pro-500-2002_v02.pdf";
const IFRS_18 = "Prezentace a zveřejňování v účetní závěrce";
const EMBED_BATCH = 40;
// Ucinnost, prechodna ustanoveni a zmeny jinych standardu.
const IFRS_FORMAL = /DATUM ÚČINNOSTI|PŘECHODN|přechodná ustanovení|^Dodatek C|ZRUŠENÍ/;
// Zneni do 31. 12. 2026 a zneni po IFRS 18 pro obdobi od 1. 1. 2027.
const IFRS_NOW = "02023R1803-20250730", IFRS_2027 = "02023R1803-20260308";
const IFRS: [string, string][] = [
  ["IAS 1", "Sestavování a zveřejňování účetní závěrky"], ["IAS 2", "Zásoby"], ["IAS 12", "Daně ze zisku"],
  ["IAS 16", "Pozemky, budovy a zařízení"], ["IAS 21", "Dopady změn měnových kurzů"], ["IAS 36", "Znehodnocení aktiv"],
  ["IAS 37", "Rezervy, podmíněné závazky a podmíněná aktiva"], ["IAS 38", "Nehmotná aktiva"],
  ["IFRS 3", "Podnikové kombinace"], ["IFRS 9", "Finanční nástroje"], ["IFRS 10", "Konsolidovaná účetní závěrka"],
  ["IFRS 13", "Ocenění reálnou hodnotou"], ["IFRS 15", "Výnosy ze smluv se zákazníky"], ["IFRS 16", "Leasingy"],
];

type Doc = { source: string; series: string; external_id: string; title: string; url: string; pdf_url: string | null; published: string | null; chunks: Chunk[] };
type Target = { rpc: string; ids: (id: string) => boolean; source: string; load: () => Promise<Doc[]> };

const cors = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
  "Access-Control-Allow-Methods": "POST, OPTIONS",
};
const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { ...cors, "Content-Type": "application/json" } });

async function download(url: string, headers: Record<string, string> = {}): Promise<Response> {
  const res = await fetch(url, { headers: { "User-Agent": "Mozilla/5.0 (compatible; ParagrAlfBot/1.0)", ...headers } });
  if (res.status !== 200) throw new Error(`${new URL(url).hostname}: HTTP ${res.status}`);
  return res;
}

const euText = async (celex: string) =>
  await (await download(`${CELLAR}/${celex}`, { "Accept": "application/xhtml+xml", "Accept-Language": "ces" })).text();

// Radky PDF: polozky se stejnou svislou polohou patri na jeden radek.
async function pdfLines(url: string): Promise<string[]> {
  const pdf = await getDocumentProxy(new Uint8Array(await (await download(url)).arrayBuffer()));
  const out: string[] = [];
  for (let n = 1; n <= pdf.numPages; n++) {
    let line = "", y: number | null = null;
    for (const it of (await (await pdf.getPage(n)).getTextContent()).items as any[]) {
      if (typeof it.str !== "string") continue;
      const at = Math.round(it.transform[5]);
      if (y !== null && Math.abs(at - y) > 3) { out.push(line); line = ""; }
      line += it.str;
      y = at;
    }
    out.push(line, `\f${n}`);
  }
  return out;
}

const TARGETS: Record<string, Target> = {
  gdpr: {
    rpc: "get_neon_mf_db_url", source: "predpis_eu", ids: (id) => id === "32016R0679",
    load: async () => [{
      source: "predpis_eu", series: "Předpisy EU", external_id: "32016R0679",
      title: "Nařízení Evropského parlamentu a Rady (EU) 2016/679 o ochraně fyzických osob v souvislosti se zpracováním osobních údajů (obecné nařízení o ochraně osobních údajů, GDPR)",
      url: `${EUR_LEX}/?uri=CELEX:32016R0679`, pdf_url: null, published: "2016-04-27",
      chunks: parseGdpr(await euText("02016R0679-20160504")),
    }],
  },
  // IFRS 18 meni IAS 7 vecne (uroky, dividendy) az pro obdobi od 1. 1. 2027, proto dve zneni.
  ias7: {
    rpc: "get_neon_ifrs_db_url", source: "eur-lex", ids: (id) => id.startsWith("IAS 7"),
    load: async () => {
      const make = async (celex: string, id: string, title: string, label: string): Promise<Doc> => ({
        source: "eur-lex", series: "IAS", external_id: id, title, url: `${EUR_LEX}/HTML/?uri=CELEX:${celex}`, pdf_url: null, published: null,
        chunks: parseIas(await euText(celex), "IAS 7", label),
      });
      return [
        await make("02023R1803-20250730", "IAS 7", "Výkaz peněžních toků (IAS 7) – znění pro účetní období začínající do 31. 12. 2026",
          "IAS 7 Výkaz peněžních toků (znění pro účetní období začínající do 31. 12. 2026)"),
        await make("02023R1803-20260308", "IAS 7 (2027)", "Výkaz peněžních toků (IAS 7) – znění po změnách IFRS 18 pro účetní období začínající od 1. 1. 2027",
          "IAS 7 Výkaz peněžních toků (znění po změnách IFRS 18, pro účetní období začínající od 1. 1. 2027)"),
      ];
    },
  },
  ifrs: {
    rpc: "get_neon_ifrs_db_url", source: "eur-lex", ids: (id) => id === "IFRS 18" || IFRS.some(([n]) => id === n || id === `${n} (2027)`),
    load: async () => {
      const [now, next] = [await euText(IFRS_NOW), await euText(IFRS_2027)];
      const docs: Doc[] = [];
      const doc = (id: string, ext: string, title: string, celex: string, chunks: Chunk[]) => docs.push({
        source: "eur-lex", series: id.split(" ")[0], external_id: ext, title,
        url: `${EUR_LEX}/HTML/?uri=CELEX:${celex}`, pdf_url: null, published: null, chunks,
      });
      for (const [id, name] of IFRS) {
        // Bez obdobi v textu vyhledavani u zaverky za rok 2026 nabizelo jen IFRS 18.
        const label = `${id} ${name}${id === "IAS 1" ? " (pro účetní závěrku za rok 2026 a starší, účetní období začínající do 31. 12. 2026)" : ""}`;
        const current = parseIas(now, id, label);
        // Zneni po IFRS 18 se lisi jen v par odstavcich; ukladaji se jen useky s vecnou zmenou.
        const lines = new Set(current.flatMap((c) => c.content.split("\n").slice(1)));
        const changed = parseIas(next, id, `${label} (znění pro účetní období začínající od 1. 1. 2027, po změnách IFRS 18)`)
          .filter((c) => !IFRS_FORMAL.test(c.heading) && c.content.split("\n").slice(1).some((l) => !lines.has(l)));
        const note = id === "IAS 1" ? "platí pro účetní období začínající do 31. 12. 2026, poté jej nahrazuje IFRS 18"
          : changed.length > 0 ? "znění pro účetní období začínající do 31. 12. 2026" : "platné znění";
        doc(id, id, `${name} (${id}) – ${note}`, IFRS_NOW, current);
        if (changed.length > 0) doc(id, `${id} (2027)`, `${name} (${id}) – části změněné IFRS 18 pro účetní období začínající od 1. 1. 2027`, IFRS_2027, changed);
      }
      // IFRS 18 je jen v novem zneni; IAS 1 zustava platny pro obdobi zacinajici do 31. 12. 2026.
      doc("IFRS 18", "IFRS 18", `${IFRS_18} (IFRS 18) – pro účetní období začínající od 1. 1. 2027, nahrazuje IAS 1`, IFRS_2027,
        parseIas(next, "IFRS 18", `IFRS 18 ${IFRS_18} (pro účetní období začínající od 1. 1. 2027)`));
      return docs;
    },
  },
  cus500: {
    rpc: "get_neon_mf_db_url", source: "cus_podnikatele", ids: (id) => id.startsWith("cus-podnikatele-"),
    load: async () => parseCusPodnikatele(await pdfLines(CUS500_PDF)).map((s): Doc => {
      const no = String(s.number).padStart(3, "0");
      return {
        source: "cus_podnikatele", series: "ČÚS pro podnikatele", external_id: `cus-podnikatele-${no}`,
        title: `Český účetní standard pro podnikatele č. ${no} – ${s.title}`, url: CUS500_PDF, pdf_url: CUS500_PDF, published: "2023-12-21", chunks: s.chunks,
      };
    }),
  },
  cus: {
    rpc: "get_neon_mf_db_url", source: "cus_podnikatele", ids: (id) => id.startsWith("cus-vybrane-"),
    load: async () => {
      const zip = await unzip(new Uint8Array(await (await download(MF_ZIP)).arrayBuffer()));
      const docs: Doc[] = [];
      for (const [name, file] of zip) {
        const n = Number(name.match(/(7\d\d)[^/]*\.docx$/)?.[1]);
        if (!CUS_TITLES[n]) continue;
        docs.push({
          source: "cus_podnikatele", series: "ČÚS pro vybrané účetní jednotky", external_id: `cus-vybrane-${n}`,
          title: `Český účetní standard pro některé vybrané účetní jednotky č. ${n} – ${CUS_TITLES[n]}`,
          url: MF_PAGE, pdf_url: null, published: "2015-12-18", chunks: parseCus(await docxLines(file), n, CUS_TITLES[n]),
        });
      }
      return docs.sort((a, b) => a.external_id.localeCompare(b.external_id));
    },
  },
};

async function embed(text: string, key: string): Promise<number[]> {
  for (let attempt = 0; ; attempt++) {
    const res = await fetch("https://generativelanguage.googleapis.com/v1beta/models/gemini-embedding-001:embedContent", {
      method: "POST",
      headers: { "Content-Type": "application/json", "x-goog-api-key": key },
      body: JSON.stringify({ content: { parts: [{ text }] }, taskType: "RETRIEVAL_DOCUMENT", outputDimensionality: 256 }),
    });
    if (res.ok) return (await res.json()).embedding.values;
    if (res.status !== 429 || attempt >= 4) throw new Error(`Gemini HTTP ${res.status}`);
    await new Promise((r) => setTimeout(r, 5000 * (attempt + 1)));
  }
}

Deno.serve(async (req: Request) => {
  if (req.method === "OPTIONS") return new Response("ok", { headers: cors });
  if (req.method !== "POST") return json({ error: "method_not_allowed" }, 405);

  const url = Deno.env.get("SUPABASE_URL")!;
  const admin = createClient(url, Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!);
  const user = createClient(url, Deno.env.get("SUPABASE_ANON_KEY")!, {
    global: { headers: { Authorization: req.headers.get("Authorization") ?? "" } },
  });
  const { data: auth } = await user.auth.getUser();
  if (!auth?.user) return json({ error: "unauthorized" }, 401);
  const { data: profile } = await admin.from("profiles").select("is_admin").eq("id", auth.user.id).single();
  if (!profile?.is_admin) return json({ error: "forbidden" }, 403);

  const body = await req.json().catch(() => ({}));
  const target = TARGETS[String(body?.what ?? "")];
  if (!target) return json({ error: "unknown_target" }, 400);

  try {
    if (!body.write && !body.embed && !body.replace && !body.range) return json({ dry_run: true, documents: await target.load() });

    const { data: dbUrl } = await admin.rpc(target.rpc);
    if (typeof dbUrl !== "string" || !dbUrl) return json({ error: "no_db_url" }, 502);
    const sql = postgresLib(dbUrl.replace(/([?&])channel_binding=[^&]*&?/, "$1").replace(/[?&]$/, ""), {
      max: 1, idle_timeout: 10, connect_timeout: 8, prepare: false,
    });
    try {
      if (body.embed) {
        const { data: key } = await admin.rpc("get_user_gemini_key", { p_user_id: auth.user.id });
        if (typeof key !== "string" || !key) return json({ error: "no_gemini_key" }, 400);
        const docs = (await sql`select id, external_id from documents where source = ${target.source}`).filter((d: any) => target.ids(d.external_id));
        const pending = await sql`
          select id, content from chunks where document_id = any(${docs.map((d: any) => d.id)}::uuid[]) and embedding is null
          order by document_id, chunk_index
        `;
        let done = 0, error: string | null = null;
        for (const c of pending.slice(0, EMBED_BATCH)) {
          try {
            const vec = await embed(c.content, key);
            await sql`update chunks set embedding = ${`[${vec.join(",")}]`}::vector where id = ${c.id}`;
            done++;
          } catch (e) { error = String(e); break; }
        }
        return json({ embedded: done, remaining: pending.length - done, error });
      }

      if (body.replace || body.range) {
        const d = (await target.load()).find((x) => x.external_id === body.id);
        if (!d || d.chunks.length === 0) return json({ error: "zadny text" }, 400);
        const have = await sql`
          select c.heading, c.content, c.embedding is not null as ready from chunks c join documents d on d.id = c.document_id
          where d.source = ${d.source} and d.external_id = ${d.external_id} order by c.chunk_index
        `;
        if (have.length === d.chunks.length && have.every((h: any, i: number) => h.ready && h.heading === d.chunks[i].heading && h.content === d.chunks[i].content)) {
          return json({ external_id: d.external_id, unchanged: true });
        }
        const { data: key } = await admin.rpc("get_user_gemini_key", { p_user_id: auth.user.id });
        if (typeof key !== "string" || !key) return json({ error: "no_gemini_key" }, 400);
        if (body.range) {
          const part: number[][] = [];
          for (const c of d.chunks.slice(Number(body.range[0]), Number(body.range[1]))) part.push(await embed(c.content, key));
          return json({ external_id: d.external_id, total: d.chunks.length, vectors: part });
        }
        const vectors: string[] = [];
        if (body.vectors) {
          const given = body.vectors as number[][];
          if (given.length !== d.chunks.length || given.some((v) => v.length !== 256 || !v.every(Number.isFinite))) return json({ error: "bad_vectors" }, 400);
          for (const v of given) vectors.push(`[${v.join(",")}]`);
        } else {
          for (const c of d.chunks) vectors.push(`[${(await embed(c.content, key)).join(",")}]`);
        }
        await sql.begin(async (tx: any) => {
          const [old] = await tx`select id from documents where source = ${d.source} and external_id = ${d.external_id}`;
          if (old) {
            await tx`delete from chunks where document_id = ${old.id}`;
            await tx`update documents set title = ${d.title}, url = ${d.url}, pdf_url = ${d.pdf_url}, published_date = ${d.published}, fetched_at = now() where id = ${old.id}`;
          }
          const id = old?.id ?? (await tx`
            insert into documents (source, series, external_id, title, url, pdf_url, published_date, is_current)
            values (${d.source}, ${d.series}, ${d.external_id}, ${d.title}, ${d.url}, ${d.pdf_url}, ${d.published}, true) returning id
          `)[0].id;
          for (const [i, c] of d.chunks.entries()) {
            await tx`insert into chunks (document_id, chunk_index, heading, content, embedding) values (${id}, ${i}, ${c.heading}, ${c.content}, ${vectors[i]}::vector)`;
          }
        });
        return json({ external_id: d.external_id, written: d.chunks.length });
      }

      const report: unknown[] = [];
      for (const d of await target.load()) {
        if (d.chunks.length === 0) { report.push({ external_id: d.external_id, error: "zadny text" }); continue; }
        await sql.begin(async (tx: any) => {
          const [old] = await tx`select id from documents where source = ${d.source} and external_id = ${d.external_id}`;
          if (old) {
            const have = await tx`select heading, content from chunks where document_id = ${old.id} order by chunk_index`;
            const same = have.length === d.chunks.length && have.every((h: any, i: number) => h.heading === d.chunks[i].heading && h.content === d.chunks[i].content);
            if (same) { report.push({ external_id: d.external_id, unchanged: true }); return; }
            await tx`delete from chunks where document_id = ${old.id}`;
            await tx`update documents set title = ${d.title}, url = ${d.url}, fetched_at = now() where id = ${old.id}`;
          }
          const id = old?.id ?? (await tx`
            insert into documents (source, series, external_id, title, url, pdf_url, published_date, is_current)
            values (${d.source}, ${d.series}, ${d.external_id}, ${d.title}, ${d.url}, ${d.pdf_url}, ${d.published}, true) returning id
          `)[0].id;
          for (const [i, c] of d.chunks.entries()) {
            await tx`insert into chunks (document_id, chunk_index, heading, content) values (${id}, ${i}, ${c.heading}, ${c.content})`;
          }
          report.push({ external_id: d.external_id, written: d.chunks.length });
        });
      }
      return json({ documents: report });
    } finally {
      await sql.end({ timeout: 3 });
    }
  } catch (e) {
    return json({ error: String(e) }, 500);
  }
});
