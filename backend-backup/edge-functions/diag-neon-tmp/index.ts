// Retired 2026-12-23: temporary diagnostic, no longer used.
Deno.serve(() => new Response(JSON.stringify({ error: "retired" }), { status: 410, headers: { "Content-Type": "application/json" } }));
