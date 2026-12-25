// Retired 2026-12-23: one-off admin utility, no longer used by the web, scripts or workflows. Original kept in repo backend-backup/.
Deno.serve(() => new Response(JSON.stringify({ error: "retired" }), { status: 410, headers: { "Content-Type": "application/json" } }));
