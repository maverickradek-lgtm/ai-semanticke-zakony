import { createClient } from "jsr:@supabase/supabase-js@2";
import postgresLib from "npm:postgres";

const postgres = ((url: string, opts?: any) =>
  postgresLib(url.replace(/([?&])channel_binding=[^&]*&?/, "$1").replace(/[?&]$/, ""), opts)) as typeof postgresLib;

const corsHeaders = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
  "Access-Control-Allow-Methods": "POST, OPTIONS",
};

const RESHARDS = ["reshard-01", "reshard-02", "reshard-03", "reshard-04", "reshard-05", "reshard-06", "reshard-07", "reshard-08", "reshard-09"];

// project getter -> popisky podle documents.source (null = jedna skupina)
const PROJECTS: { rpc: string; label: string; bySource?: Record<string, string> }[] = [
  { rpc: "get_neon_mf_db_url", label: "Metodiky MF", bySource: { mf_chj: "Metodiky MF (CHJ)", cus_podnikatele: "České účetní standardy", predpis_eu: "Předpisy EU" } },
  { rpc: "get_neon_fs_db_url", label: "Finanční správa – Pokyny D" },
  { rpc: "get_neon_celni_db_url", label: "Celní správa – metodiky" },
  { rpc: "get_neon_mv_db_url", label: "Ministerstvo vnitra – Věstník vlády" },
  { rpc: "get_neon_eru_db_url", label: "ERÚ – metodiky regulace" },
  { rpc: "get_neon_mmr_db_url", label: "MMR – stavební zákon (metodiky)" },
  { rpc: "get_neon_uoou_db_url", label: "ÚOOÚ – doporučení a metodiky" },
  { rpc: "get_neon_ifrs_db_url", label: "IFRS / IAS" },
  { rpc: "get_neon_uohs_db_url", label: "ÚOHS", bySource: { uohs: "Rozhodnutí ÚOHS", soudni_prezkum: "Soudní přezkum rozhodnutí ÚOHS" } },
];

type Row = { label: string; docs: number; last_update: string | null };
let cache: { at: number; rows: Row[] } | null = null;

function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { ...corsHeaders, "Content-Type": "application/json" } });
}

async function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
  return await Promise.race([p, new Promise<never>((_, rej) => setTimeout(() => rej(new Error("timeout")), ms))]);
}

async function groupQuery(sql: any, groupExpr: string): Promise<{ g: string | null; docs: number; last: Date | null }[]> {
  for (const col of ["updated_at", "created_at", null]) {
    try {
      const q = col
        ? `select ${groupExpr} as g, count(*)::int as docs, max(${col}) as last from documents where is_current is not false group by 1`
        : `select ${groupExpr} as g, count(*)::int as docs, null as last from documents where is_current is not false group by 1`;
      const rows = await withTimeout(sql.unsafe(q), 7000);
      return (rows as any[]).map((r) => ({ g: r.g, docs: Number(r.docs), last: r.last ? new Date(r.last) : null }));
    } catch { /* zkus dalsi variantu */ }
  }
  return [];
}

async function compute(admin: ReturnType<typeof createClient>): Promise<Row[]> {
  const acc = new Map<string, { docs: number; last: Date | null }>();
  const add = (label: string, docs: number, last: Date | null) => {
    const cur = acc.get(label) ?? { docs: 0, last: null };
    cur.docs += docs;
    if (last && (!cur.last || last > cur.last)) cur.last = last;
    acc.set(label, cur);
  };

  await Promise.all([
    ...RESHARDS.map(async (shard) => {
      try {
        const { data: url } = await admin.rpc("get_neon_zakony_db_url", { p_shard: shard });
        if (!url || typeof url !== "string") return;
        const sql = postgres(url, { max: 1, idle_timeout: 5, connect_timeout: 8, prepare: false });
        try {
          const rows = await groupQuery(sql, "doc_type");
          for (const r of rows) {
            if (r.g === "duvodova_zprava") add("Důvodové zprávy (psp.cz)", r.docs, r.last);
            else add("Zákony a předpisy (e-Sbírka)", r.docs, r.last);
          }
        } finally { try { await sql.end({ timeout: 2 }); } catch { /* ignore */ } }
      } catch { /* shard preskocen */ }
    }),
    ...PROJECTS.map(async (p) => {
      try {
        const { data: url } = await admin.rpc(p.rpc);
        if (!url || typeof url !== "string") return;
        const sql = postgres(url, { max: 1, idle_timeout: 5, connect_timeout: 8, prepare: false });
        try {
          const rows = await groupQuery(sql, p.bySource ? "source" : "'x'");
          for (const r of rows) add(p.bySource ? (p.bySource[r.g ?? ""] ?? p.label) : p.label, r.docs, r.last);
        } finally { try { await sql.end({ timeout: 2 }); } catch { /* ignore */ } }
      } catch { /* projekt preskocen */ }
    }),
  ]);

  const order = ["Zákony a předpisy (e-Sbírka)", "Důvodové zprávy (psp.cz)"];
  return Array.from(acc.entries())
    .map(([label, v]) => ({ label, docs: v.docs, last_update: v.last ? v.last.toISOString().slice(0, 10) : null }))
    .sort((a, b) => {
      const ia = order.indexOf(a.label), ib = order.indexOf(b.label);
      if (ia >= 0 || ib >= 0) return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib);
      return a.label.localeCompare(b.label, "cs");
    });
}

Deno.serve(async (req: Request) => {
  if (req.method === "OPTIONS") return new Response("ok", { headers: corsHeaders });
  try {
    const supabaseUrl = Deno.env.get("SUPABASE_URL")!;
    const userClient = createClient(supabaseUrl, Deno.env.get("SUPABASE_ANON_KEY")!, {
      global: { headers: { Authorization: req.headers.get("Authorization") ?? "" } },
    });
    const { data: u, error } = await userClient.auth.getUser();
    if (error || !u?.user) return json({ error: "unauthorized" }, 401);

    if (cache && Date.now() - cache.at < 30 * 60 * 1000) return json({ rows: cache.rows, cached: true });
    const admin = createClient(supabaseUrl, Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!);
    const rows = await compute(admin);
    cache = { at: Date.now(), rows };
    return json({ rows, cached: false });
  } catch (e) {
    return json({ error: String(e) }, 500);
  }
});
