import { createClient } from "jsr:@supabase/supabase-js@2";
import postgres from "npm:postgres";
const cors = { "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type", "Access-Control-Allow-Methods": "POST, OPTIONS" };
Deno.serve(async (req: Request) => {
  if (req.method === "OPTIONS") return new Response("ok", { headers: cors });
  const out: Record<string, unknown> = {};
  try {
    const admin = createClient(Deno.env.get("SUPABASE_URL")!, Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!);
    const { data: url0, error } = await admin.rpc("get_neon_zakony_db_url", { p_shard: "reshard-01" });
    out.rpcError = error ? String(error.message) : null;
    if (typeof url0 === "string") {
      const url = url0.replace(/([?&])channel_binding=[^&]*&?/, "$1").replace(/[?&]$/, "");
      const sql = postgres(url, { max: 1, connect_timeout: 8, prepare: false });
      try {
        const r = await sql`select 1 as x`;
        out.select1 = r[0]?.x;
        const m = await sql`select count(*)::int c from match_chunks((select embedding from chunks where embedding is not null limit 1), 3, 0.55, null)`;
        out.match = m[0]?.c;
      } catch (e) {
        out.sqlError = String(e).replace(/\/\/[^@\s]*@/g, "//***@");
      }
      try { await sql.end({ timeout: 1 }); } catch (_) {}
    }
  } catch (e) {
    out.fatal = String(e).replace(/\/\/[^@\s]*@/g, "//***@");
  }
  return new Response(JSON.stringify(out), { headers: { ...cors, "Content-Type": "application/json" } });
});
