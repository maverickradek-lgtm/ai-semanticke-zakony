// Rozhodnicek: vyhledavani v usnesenich vlady a Poslanecke snemovny.
// Cte VYHRADNE z oddelene Neon databaze (secret NEON_ROZHODNICEK_DB_URL), hlavni databaze Paragralfu se nedotyka.
import { createClient } from "jsr:@supabase/supabase-js@2";
import postgres from "npm:postgres";

const corsHeaders = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
  "Access-Control-Allow-Methods": "POST, OPTIONS",
};

const EMBED_MODEL = "gemini-embedding-001";
const EMBED_DIM = 256;
const EMBED_TIMEOUT_MS = 15_000;
const MIN_FULLTEXT_HITS = 5;

let sqlClient: ReturnType<typeof postgres> | null = null;
function getSql() {
  if (sqlClient) return sqlClient;
  const url = Deno.env.get("NEON_ROZHODNICEK_DB_URL");
  if (!url) return null;
  sqlClient = postgres(url, { max: 2, idle_timeout: 20, connect_timeout: 20, prepare: false });
  return sqlClient;
}

function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { ...corsHeaders, "Content-Type": "application/json" } });
}

function parseFrom(s: unknown): string | null {
  const m = typeof s === "string" ? s.trim().match(/^(\d{4})(?:-(\d{1,2}))?$/) : null;
  if (!m) return null;
  return `${m[1]}-${String(m[2] ?? "1").padStart(2, "0")}-01`;
}
function parseTo(s: unknown): string | null {
  const m = typeof s === "string" ? s.trim().match(/^(\d{4})(?:-(\d{1,2}))?$/) : null;
  if (!m) return null;
  const y = parseInt(m[1], 10);
  const mo = m[2] ? parseInt(m[2], 10) : 12;
  const last = new Date(Date.UTC(y, mo, 0)).getUTCDate();
  return `${m[1]}-${String(mo).padStart(2, "0")}-${String(last).padStart(2, "0")}`;
}

async function embedQuery(query: string, geminiKey: string): Promise<number[] | null> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), EMBED_TIMEOUT_MS);
  try {
    const res = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/${EMBED_MODEL}:embedContent`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "x-goog-api-key": geminiKey },
      body: JSON.stringify({
        content: { parts: [{ text: query }] },
        taskType: "RETRIEVAL_QUERY",
        outputDimensionality: EMBED_DIM,
      }),
      signal: controller.signal,
    });
    if (!res.ok) return null;
    const j = await res.json();
    let v = j?.embedding?.values;
    if (!Array.isArray(v)) return null;
    const norm = Math.sqrt(v.reduce((s: number, x: number) => s + x * x, 0));
    if (norm > 0) v = v.map((x: number) => x / norm);
    return v;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

Deno.serve(async (req: Request) => {
  if (req.method === "OPTIONS") return new Response("ok", { headers: corsHeaders });
  if (req.method !== "POST") return json({ error: "method_not_allowed" }, 405);

  try {
    const authHeader = req.headers.get("Authorization") ?? "";
    const supabaseUrl = Deno.env.get("SUPABASE_URL")!;
    const anonKey = Deno.env.get("SUPABASE_ANON_KEY")!;
    const serviceKey = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!;

    const userClient = createClient(supabaseUrl, anonKey, { global: { headers: { Authorization: authHeader } } });
    const { data: userData, error: userErr } = await userClient.auth.getUser();
    if (userErr || !userData?.user) return json({ error: "unauthorized" }, 401);
    const userId = userData.user.id;

    const adminClient = createClient(supabaseUrl, serviceKey);
    const { data: profile } = await adminClient.from("profiles").select("status").eq("id", userId).single();
    if (!profile || !["approved", "pending"].includes(profile.status)) {
      return json({ error: "not_approved", message: "Váš účet ještě není schválen." }, 403);
    }

    const sql = getSql();
    if (!sql) return json({ error: "db_not_configured" }, 502);

    const body = await req.json().catch(() => ({}));
    const action = body?.action ?? "search";

    if (action === "stats") {
      const byOrgan = await sql`
        select organ, rok, count(*)::int as n from documents group by organ, rok order by organ, rok`;
      const tot = await sql`
        select (select count(*) from documents)::int as docs,
               (select count(*) from chunks)::int as chunks,
               (select count(*) from chunks where embedding is not null)::int as embedded,
               (select min(datum) from documents) as od, (select max(datum) from documents) as do`;
      return json({ by_organ_year: byOrgan, totals: tot[0] });
    }

    if (action === "doc") {
      const id = parseInt(body?.id, 10);
      if (!id) return json({ error: "missing_id" }, 400);
      const rows = await sql`
        select id, organ, cislo, rok, datum, volebni_obdobi, nazev, material_cj, zdroj_url, soubor_url, text_plny
        from documents where id = ${id}`;
      if (!rows.length) return json({ error: "not_found" }, 404);
      return json({ doc: rows[0] });
    }

    if (action !== "search") return json({ error: "unknown_action" }, 400);

    const query: string = (body?.query ?? "").toString().trim().slice(0, 500);
    if (!query) return json({ error: "missing_query" }, 400);
    const limit = Math.min(Math.max(parseInt(body?.limit, 10) || 20, 1), 50);
    const offset = Math.max(parseInt(body?.offset, 10) || 0, 0);
    const mode: string = ["auto", "fulltext", "semantic"].includes(body?.mode) ? body.mode : "auto";
    const organ = body?.organ === "vlada" || body?.organ === "ps" ? body.organ : null;
    const dFrom = parseFrom(body?.od);
    const dTo = parseTo(body?.do);

    const filt = sql`
      ${organ ? sql`and d.organ = ${organ}` : sql``}
      ${dFrom ? sql`and d.datum >= ${dFrom}::date` : sql``}
      ${dTo ? sql`and d.datum <= ${dTo}::date` : sql``}`;

    const cols = (r: any, extra: Record<string, unknown>) => ({
      id: r.id, organ: r.organ, cislo: r.cislo, rok: r.rok, datum: r.datum, nazev: r.nazev,
      zdroj_url: r.zdroj_url, soubor_url: r.soubor_url, snippet: r.snippet, ...extra,
    });

    const num = query.match(/^\s*(?:č\.?\s*)?(\d{1,4})\s*\/\s*(\d{4})\s*$/i);
    if (num && offset === 0) {
      const rows = await sql`
        select d.id, d.organ, d.cislo, d.rok, d.datum, d.nazev, d.zdroj_url, d.soubor_url,
               left(d.text_plny, 500) as snippet
        from documents d where d.cislo = ${parseInt(num[1], 10)} and d.rok = ${parseInt(num[2], 10)} ${filt}
        order by d.organ`;
      if (rows.length) {
        return json({ results: rows.map((r: any) => cols(r, { match: "cislo" })), total: rows.length, mode_used: ["cislo"], semantic_used: false });
      }
    }

    const results: any[] = [];
    const seen = new Set<number>();
    const modeUsed: string[] = [];
    let total = 0;
    let semanticNote: string | null = null;

    const fulltext = async (relaxed: boolean) => {
      const tq = relaxed
        ? sql`replace(plainto_tsquery('simple', cz_search_text(${query}))::text, ' & ', ' | ')::tsquery`
        : sql`plainto_tsquery('simple', cz_search_text(${query}))`;
      const cnt = await sql`
        select count(distinct d.id)::int as n from chunks c join documents d on d.id = c.document_id
        where c.search_tsv @@ ${tq} ${filt}`;
      const rows = await sql`
        select * from (
          select distinct on (d.id) d.id, d.organ, d.cislo, d.rok, d.datum, d.nazev, d.zdroj_url, d.soubor_url,
                 left(c.content, 500) as snippet, ts_rank_cd(c.search_tsv, ${tq}) as rank
          from chunks c join documents d on d.id = c.document_id
          where c.search_tsv @@ ${tq} ${filt}
          order by d.id, ts_rank_cd(c.search_tsv, ${tq}) desc
        ) s order by rank desc, datum desc nulls last
        limit ${limit} offset ${offset}`;
      return { n: cnt[0]?.n ?? 0, rows };
    };

    if (mode !== "semantic") {
      const ft = await fulltext(false);
      modeUsed.push("fulltext");
      total = ft.n;
      for (const r of ft.rows as any[]) {
        seen.add(r.id);
        results.push(cols(r, { match: "fulltext", score: Number(r.rank) }));
      }
    }

    const needSemantic = mode === "semantic" || (mode === "auto" && results.length < MIN_FULLTEXT_HITS && offset === 0);
    let semanticUsed = false;
    if (needSemantic) {
      const { data: geminiKey } = await adminClient.rpc("get_user_gemini_key", { p_user_id: userId });
      if (!geminiKey) {
        semanticNote = "no_gemini_key";
      } else {
        const emb = await embedQuery(query, geminiKey as string);
        if (!emb) {
          semanticNote = "embedding_unavailable";
        } else {
          const vec = `[${emb.join(",")}]`;
          const rows = await sql`
            select s.id, s.organ, s.cislo, s.rok, s.datum, s.nazev, s.zdroj_url, s.soubor_url, s.snippet, s.sim from (
              select d.id, d.organ, d.cislo, d.rok, d.datum, d.nazev, d.zdroj_url, d.soubor_url,
                     left(c.content, 500) as snippet, 1 - (c.embedding <=> ${vec}::vector) as sim
              from chunks c join documents d on d.id = c.document_id
              where c.embedding is not null ${filt}
              order by c.embedding <=> ${vec}::vector
              limit 80
            ) s`;
          if (!rows.length) semanticNote = "no_embeddings_yet";
          const bestByDoc = new Map<number, any>();
          for (const r of rows as any[]) {
            const prev = bestByDoc.get(r.id);
            if (!prev || Number(r.sim) > Number(prev.sim)) bestByDoc.set(r.id, r);
          }
          const sem = [...bestByDoc.values()]
            .filter((r) => Number(r.sim) >= 0.45)
            .sort((a, b) => Number(b.sim) - Number(a.sim));
          for (const r of sem) {
            if (seen.has(r.id)) continue;
            seen.add(r.id);
            results.push(cols(r, { match: "semantic", score: Number(r.sim) }));
            if (results.length >= limit) break;
          }
          semanticUsed = true;
          modeUsed.push("semantic");
          total = Math.max(total, results.length);
        }
      }
    }

    if (mode === "auto" && !semanticUsed && results.length < MIN_FULLTEXT_HITS && offset === 0) {
      const ft = await fulltext(true);
      let added = 0;
      for (const r of ft.rows as any[]) {
        if (seen.has(r.id)) continue;
        seen.add(r.id);
        results.push(cols(r, { match: "fulltext_volne", score: Number(r.rank) }));
        added++;
      }
      if (added) {
        modeUsed.push("fulltext_volne");
        total = Math.max(total, ft.n);
      }
    }

    return json({ results, total, mode_used: modeUsed, semantic_used: semanticUsed, semantic_note: semanticNote });
  } catch (e) {
    return json({ error: String(e) }, 500);
  }
});
