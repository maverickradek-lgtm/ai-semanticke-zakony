// Retired 2026-12-28: one-off import of annexes (235/2004, 283/2021) finished. Original kept in git history (branch prilohy-zakonu).
Deno.serve(() => new Response(JSON.stringify({ error: "retired" }), { status: 410, headers: { "Content-Type": "application/json" } }));
