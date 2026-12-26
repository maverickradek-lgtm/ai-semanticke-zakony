import { createClient } from "jsr:@supabase/supabase-js@2";
import postgresLib from "npm:postgres";
import { type Fragment, groupPrilohy, splitContent } from "./prilohy.ts";

// Jednorazove doplneni priloh k predpisum, ktere uz v reshardech jsou (vsechna ulozena zneni).
// Jen pro spravce, jen pro predpisy ze seznamu. Bez { "write": true } nic nezapise.
// Existujici useky nemeni; zneni, ktere uz prilohy ma, preskoci.
const ALLOWED = new Set(["235/2004", "283/2021"]);
const API = "https://api.e-sbirka.gov.cz";
const RESHARDS = [1, 2, 3, 4, 5, 6, 7, 8, 9].map((n) => `reshard-0${n}`);

const cors = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
  "Access-Control-Allow-Methods": "POST, OPTIONS",
};
const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { ...cors, "Content-Type": "application/json" } });

const connect = (url: string) =>
  postgresLib(url.replace(/([?&])channel_binding=[^&]*&?/, "$1").replace(/[?&]$/, ""), {
    max: 1, idle_timeout: 10, connect_timeout: 8, prepare: false,
  });

async function fetchFragments(staleUrl: string, apiKey: string): Promise<Fragment[]> {
  const out: Fragment[] = [];
  for (let page = 0, pages = 1; page < pages; page++) {
    const res = await fetch(`${API}/dokumenty-sbirky/${encodeURIComponent(staleUrl)}/fragmenty?cisloStranky=${page}`, {
      headers: { "esel-api-access-key": apiKey },
    });
    if (!res.ok) throw new Error(`e-Sbirka ${res.status}`);
    const body = await res.json();
    pages = body.pocetStranek ?? 1;
    out.push(...(body.seznam ?? []).filter(Boolean));
  }
  return out;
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
  const law = String(body?.law ?? "");
  const write = body?.write === true;
  if (!ALLOWED.has(law)) return json({ error: "law_not_allowed" }, 400);

  const { data: apiKey } = await admin.rpc("get_esbirka_api_key");
  if (!apiKey) return json({ error: "no_api_key" }, 500);

  const cache = new Map<string, Fragment[]>();
  const report: Record<string, unknown>[] = [];
  for (const shard of RESHARDS) {
    const { data: dbUrl } = await admin.rpc("get_neon_zakony_db_url", { p_shard: shard });
    if (typeof dbUrl !== "string" || !dbUrl) continue;
    const sql = connect(dbUrl);
    try {
      const docs = await sql`
        select d.id::text as id, d.url, d.is_current, max(c.chunk_index)::int as last_index,
               count(*) filter (where c.heading like 'Příloha%')::int as existing
        from documents d join chunks c on c.document_id = d.id
        where split_part(d.external_id, '#', 1) = ${law + " Sb."} and d.doc_type <> 'duvodova_zprava'
        group by d.id order by d.url
      `;
      for (const d of docs) {
        const row: Record<string, unknown> = { shard, url: d.url, is_current: d.is_current };
        report.push(row);
        const m = String(d.url ?? "").match(/\/sb\/\d{4}\/\d+\/\d{4}-\d{2}-\d{2}$/);
        if (!m) { row.skipped = "url bez data zneni"; continue; }
        if (d.existing > 0) { row.skipped = "prilohy uz ma"; continue; }
        try {
          if (!cache.has(m[0])) cache.set(m[0], await fetchFragments(m[0], apiKey));
          const prilohy = groupPrilohy(cache.get(m[0])!);
          const chunks = prilohy.flatMap((p) => splitContent(p.content).map((content) => ({ heading: p.heading, content })));
          row.prilohy = prilohy.map((p) => `${p.heading}: ${p.content.length}`);
          if (write && chunks.length > 0) {
            await sql.begin(async (tx) => {
              for (const [i, c] of chunks.entries()) {
                await tx`
                  insert into chunks (id, document_id, chunk_index, heading, content, search_tsv)
                  values (${crypto.randomUUID()}, ${d.id}, ${d.last_index + 1 + i}, ${c.heading}, ${c.content},
                          to_tsvector('simple', cz_search_text(${c.content}::text)))
                `;
              }
            });
            row.written = chunks.length;
          }
        } catch (e) {
          row.error = String(e);
        }
      }
    } catch (e) {
      report.push({ shard, error: String(e) });
    } finally {
      await sql.end({ timeout: 3 });
    }
  }
  return json({ law, write, documents: report });
});
